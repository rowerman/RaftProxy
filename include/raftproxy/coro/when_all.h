#ifndef RAFTPROXY_CORO_WHEN_ALL_H_
#define RAFTPROXY_CORO_WHEN_ALL_H_

#include <atomic>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include "raftproxy/coro/task.h"

namespace raftproxy {

// 判断类型本身是否提供协程等待器接口。
template <typename A>
concept Awaitable = requires(A awaiter,
                             std::coroutine_handle<> handle) {
  { awaiter.await_ready() } -> std::convertible_to<bool>;
  awaiter.await_suspend(handle);
  awaiter.await_resume();
};

namespace detail {

// 汇总所有子任务的完成状态、结果和父协程句柄。
template <typename T>
class WhenAllState {
 public:
  explicit WhenAllState(std::size_t count)
      : remaining_(count),
        values_(count),
        errors_(count) {}

  void SetValue(std::size_t index, T value) {
    std::lock_guard<std::mutex> lock(mutex_);
    values_[index].emplace(std::move(value));
  }

  void SetError(std::size_t index, std::exception_ptr error) {
    std::lock_guard<std::mutex> lock(mutex_);
    errors_[index] = std::move(error);
  }

  // 标记一个子任务完成，返回它是否为最后一个。
  bool CompleteOne() {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool last =
        remaining_.fetch_sub(1, std::memory_order_acq_rel) == 1;
    if (last) {
      completed_ = true;
    }
    return last;
  }

  bool IsComplete() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return completed_;
  }

  // 父协程尚未完成时保存句柄；已完成则返回 false。
  bool SetContinuation(std::coroutine_handle<> continuation) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (completed_) {
      return false;
    }
    continuation_ = continuation;
    return true;
  }

  // 取出父协程句柄，供最后完成的 runner 对称转移。
  std::coroutine_handle<> TakeContinuation() {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::exchange(continuation_, {});
  }

  std::vector<T> TakeValues() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (std::exception_ptr& error : errors_) {
      if (error) {
        std::rethrow_exception(error);
      }
    }

    std::vector<T> values;
    values.reserve(values_.size());
    for (std::optional<T>& value : values_) {
      if (!value.has_value()) {
        throw std::logic_error("WhenAll 子任务缺少结果");
      }
      values.push_back(std::move(*value));
    }
    return values;
  }

 private:
  mutable std::mutex mutex_;
  std::atomic<std::size_t> remaining_;
  bool completed_ = false;
  std::coroutine_handle<> continuation_{};
  std::vector<std::optional<T>> values_;
  std::vector<std::exception_ptr> errors_;
};

template <typename T>
class WhenAllWaitAwaiter {
 public:
  explicit WhenAllWaitAwaiter(
      std::shared_ptr<WhenAllState<T>> state)
      : state_(std::move(state)) {}

  bool await_ready() const { return state_->IsComplete(); }

  bool await_suspend(std::coroutine_handle<> continuation) {
    return state_->SetContinuation(continuation);
  }

  void await_resume() const noexcept {}

 private:
  std::shared_ptr<WhenAllState<T>> state_;
};

template <typename T>
class ParentTransferAwaiter {
 public:
  explicit ParentTransferAwaiter(
      std::shared_ptr<WhenAllState<T>> state)
      : state_(std::move(state)) {}

  bool await_ready() const noexcept { return false; }

  std::coroutine_handle<> await_suspend(
      std::coroutine_handle<>) const noexcept {
    const std::coroutine_handle<> parent = state_->TakeContinuation();
    return parent ? parent : std::noop_coroutine();
  }

  void await_resume() const noexcept {}

 private:
  std::shared_ptr<WhenAllState<T>> state_;
};

template <typename T>
Task<void> RunOne(std::shared_ptr<WhenAllState<T>> state,
                  Task<T> task,
                  std::size_t index) {
  try {
    T value = co_await std::move(task);
    try {
      state->SetValue(index, std::move(value));
    } catch (...) {
      state->SetError(index, std::current_exception());
    }
  } catch (...) {
    state->SetError(index, std::current_exception());
  }

  if (state->CompleteOne()) {
    co_await ParentTransferAwaiter<T>(std::move(state));
  }
}

}  // namespace detail

// 并发等待全部任务完成，并按输入顺序返回结果。
template <typename T>
Task<std::vector<T>> WhenAll(std::vector<Task<T>> tasks) {
  static_assert(!std::is_void_v<T>, "WhenAll 暂不支持 Task<void>");
  if (tasks.empty()) {
    co_return std::vector<T>{};
  }

  const std::size_t task_count = tasks.size();
  auto state = std::make_shared<detail::WhenAllState<T>>(task_count);
  std::vector<Task<void>> runners;
  runners.reserve(task_count);

  for (std::size_t index = 0; index < task_count; ++index) {
    runners.push_back(detail::RunOne(
        state, std::move(tasks[index]), index));
  }

  // 每个 runner 先推进到首个真实挂起点，从而并发启动全部任务。
  for (Task<void>& runner : runners) {
    runner.Resume();
  }

  co_await detail::WhenAllWaitAwaiter<T>(state);
  co_return state->TakeValues();
}

}  // namespace raftproxy

#endif  // RAFTPROXY_CORO_WHEN_ALL_H_
