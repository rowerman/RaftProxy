#ifndef RAFTPROXY_CORO_TASK_H_
#define RAFTPROXY_CORO_TASK_H_

#include <concepts>
#include <coroutine>
#include <exception>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace raftproxy {
namespace detail {

using TaskDispatchQueue = std::vector<std::coroutine_handle<>>;
inline thread_local TaskDispatchQueue* current_task_dispatch_queue = nullptr;

// 保存父协程，并在子协程结束后通过对称转移恢复它。
class TaskPromiseBase {
 public:
  struct FinalAwaiter {
    bool await_ready() const noexcept { return false; }

    template <typename Promise>
    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<Promise> handle) const noexcept {
      const std::coroutine_handle<> continuation =
          handle.promise().continuation_;
      if (continuation && current_task_dispatch_queue) {
        current_task_dispatch_queue->push_back(continuation);
        return std::noop_coroutine();
      }
      return continuation ? continuation : std::noop_coroutine();
    }

    void await_resume() const noexcept {}
  };

  std::suspend_always initial_suspend() noexcept { return {}; }
  FinalAwaiter final_suspend() noexcept { return {}; }

  std::coroutine_handle<> continuation_{};
};

// 顶层任务使用显式队列推进，避免 Sanitizer 阻止尾调用后积累物理栈。
template <typename Handle>
void ResumeCoroutine(Handle root) {
  if (!root || root.done()) {
    return;
  }

  TaskDispatchQueue* const previous = current_task_dispatch_queue;
  TaskDispatchQueue pending;
  current_task_dispatch_queue = &pending;

  root.resume();
  while (!pending.empty()) {
    std::coroutine_handle<> next = pending.back();
    pending.pop_back();
    if (next && !next.done()) {
      next.resume();
    }
  }

  current_task_dispatch_queue = previous;
}

}  // namespace detail

// 惰性启动、可移动的协程任务。
template <typename T>
class Task {
  static_assert(!std::is_void_v<T>, "Task<void> 使用专用实现");
  static_assert(!std::is_reference_v<T>, "Task 不保存引用结果");

 public:
  struct promise_type : detail::TaskPromiseBase {
    Task get_return_object() noexcept {
      return Task{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    template <typename U>
      requires std::constructible_from<T, U>
    void return_value(U&& value) {
      result_.template emplace<1>(std::forward<U>(value));
    }

    void unhandled_exception() noexcept {
      result_.template emplace<2>(std::current_exception());
    }

    std::variant<std::monostate, T, std::exception_ptr> result_;
  };

  using handle_type = std::coroutine_handle<promise_type>;

  Task(const Task&) = delete;
  Task& operator=(const Task&) = delete;

  Task(Task&& other) noexcept
      : handle_(std::exchange(other.handle_, {})) {}

  Task& operator=(Task&& other) noexcept {
    if (this == &other) {
      return *this;
    }
    if (handle_) {
      handle_.destroy();
    }
    handle_ = std::exchange(other.handle_, {});
    return *this;
  }

  ~Task() {
    if (handle_) {
      handle_.destroy();
    }
  }

  // 驱动顶层任务恢复；任务完成后调用无效果。
  void Resume() { detail::ResumeCoroutine(handle_); }

  // 判断任务是否已结束；移动后的空任务视为已结束。
  bool Done() const noexcept {
    return !handle_ || handle_.done();
  }

  // 读取顶层任务结果；异常结果会在此重新抛出。
  T Result() && {
    if (!handle_ || !handle_.done()) {
      throw std::logic_error("Task 尚未完成");
    }

    auto& result = handle_.promise().result_;
    if (std::holds_alternative<std::exception_ptr>(result)) {
      std::rethrow_exception(std::get<std::exception_ptr>(result));
    }
    if (std::holds_alternative<T>(result)) {
      return std::move(std::get<T>(result));
    }
    throw std::logic_error("Task 没有有效结果");
  }

  class Awaiter {
   public:
    explicit Awaiter(Task* task) noexcept : task_(task) {}

    bool await_ready() const noexcept { return task_->Done(); }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> awaiting) noexcept {
      handle_type child = task_->handle_;
      if (!child) {
        return awaiting;
      }
      child.promise().continuation_ = awaiting;
      if (detail::current_task_dispatch_queue) {
        detail::current_task_dispatch_queue->push_back(child);
        return std::noop_coroutine();
      }
      return child;
    }

    T await_resume() { return std::move(*task_).Result(); }

   private:
    Task* task_;
  };

  Awaiter operator co_await() && noexcept { return Awaiter{this}; }

 private:
  friend struct promise_type;

  explicit Task(handle_type handle) noexcept : handle_(handle) {}

  handle_type handle_;
};

// void 任务不保存值，只保留完成状态和异常。
template <>
class Task<void> {
 public:
  struct promise_type : detail::TaskPromiseBase {
    Task get_return_object() noexcept {
      return Task{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    void return_void() noexcept {}

    void unhandled_exception() noexcept {
      result_.template emplace<1>(std::current_exception());
    }

    std::variant<std::monostate, std::exception_ptr> result_;
  };

  using handle_type = std::coroutine_handle<promise_type>;

  Task(const Task&) = delete;
  Task& operator=(const Task&) = delete;

  Task(Task&& other) noexcept
      : handle_(std::exchange(other.handle_, {})) {}

  Task& operator=(Task&& other) noexcept {
    if (this == &other) {
      return *this;
    }
    if (handle_) {
      handle_.destroy();
    }
    handle_ = std::exchange(other.handle_, {});
    return *this;
  }

  ~Task() {
    if (handle_) {
      handle_.destroy();
    }
  }

  // 驱动顶层任务恢复；任务完成后调用无效果。
  void Resume() { detail::ResumeCoroutine(handle_); }

  // 判断任务是否已结束；移动后的空任务视为已结束。
  bool Done() const noexcept {
    return !handle_ || handle_.done();
  }

  // 读取顶层任务结果；异常结果会在此重新抛出。
  void Result() && {
    if (!handle_ || !handle_.done()) {
      throw std::logic_error("Task 尚未完成");
    }

    auto& result = handle_.promise().result_;
    if (std::holds_alternative<std::exception_ptr>(result)) {
      std::rethrow_exception(std::get<std::exception_ptr>(result));
    }
    if (!std::holds_alternative<std::monostate>(result)) {
      throw std::logic_error("Task 没有有效结果");
    }
  }

  class Awaiter {
   public:
    explicit Awaiter(Task* task) noexcept : task_(task) {}

    bool await_ready() const noexcept { return task_->Done(); }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> awaiting) noexcept {
      handle_type child = task_->handle_;
      if (!child) {
        return awaiting;
      }
      child.promise().continuation_ = awaiting;
      if (detail::current_task_dispatch_queue) {
        detail::current_task_dispatch_queue->push_back(child);
        return std::noop_coroutine();
      }
      return child;
    }

    void await_resume() { std::move(*task_).Result(); }

   private:
    Task* task_;
  };

  Awaiter operator co_await() && noexcept { return Awaiter{this}; }

 private:
  friend struct promise_type;

  explicit Task(handle_type handle) noexcept : handle_(handle) {}

  handle_type handle_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_CORO_TASK_H_
