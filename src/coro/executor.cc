#include "raftproxy/coro/executor.h"

#include <stdexcept>
#include <utility>

#include "raftkv/net/event_loop.h"

namespace raftproxy {
namespace {

// 只恢复仍有效且未结束的协程帧。
void ResumeIfPending(std::coroutine_handle<> handle) {
  if (handle && !handle.done()) {
    handle.resume();
  }
}

// AsyncSleep 的一次性定时等待器。
class SleepAwaiter {
 public:
  SleepAwaiter(raftkv::EventLoop* loop, uint64_t delay_ms)
      : loop_(loop), delay_ms_(delay_ms) {}

  bool await_ready() const noexcept { return false; }

  void await_suspend(std::coroutine_handle<> handle) {
    loop_->RunAfter(delay_ms_,
                    [loop = loop_, handle] {
                      ScheduleOnLoop(loop, handle);
                    });
  }

  void await_resume() const noexcept {}

 private:
  raftkv::EventLoop* loop_;
  uint64_t delay_ms_;
};

}  // namespace

void ScheduleOnLoop(raftkv::EventLoop* loop,
                    std::coroutine_handle<> handle) {
  if (loop == nullptr) {
    throw std::invalid_argument("EventLoop 不能为空");
  }
  if (!handle) {
    return;
  }

  if (loop->IsInLoopThread()) {
    ResumeIfPending(handle);
    return;
  }
  loop->QueueInLoop([handle] { ResumeIfPending(handle); });
}

Task<void> AsyncSleep(raftkv::EventLoop* loop, uint64_t delay_ms) {
  if (loop == nullptr) {
    throw std::invalid_argument("EventLoop 不能为空");
  }
  co_await SleepAwaiter(loop, delay_ms);
}

class AsyncEvent::Awaiter {
 public:
  explicit Awaiter(AsyncEvent* event) noexcept : event_(event) {}

  bool await_ready() const {
    std::lock_guard<std::mutex> lock(event_->mutex_);
    return event_->signaled_;
  }

  void await_suspend(std::coroutine_handle<> handle) {
    bool signaled = false;
    {
      std::lock_guard<std::mutex> lock(event_->mutex_);
      signaled = event_->signaled_;
      if (!signaled) {
        event_->waiters_.push_back(handle);
      }
    }

    // await_ready 后到注册期间可能已被 Notify，需要立即投递恢复。
    if (signaled) {
      ScheduleOnLoop(event_->loop_, handle);
    }
  }

  void await_resume() const noexcept {}

 private:
  AsyncEvent* event_;
};

AsyncEvent::AsyncEvent(raftkv::EventLoop* loop) : loop_(loop) {
  if (loop_ == nullptr) {
    throw std::invalid_argument("EventLoop 不能为空");
  }
}

Task<void> AsyncEvent::Wait() {
  co_await Awaiter(this);
}

void AsyncEvent::Notify() {
  std::vector<std::coroutine_handle<>> waiters;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    signaled_ = true;
    waiters.swap(waiters_);
  }

  // 调度在锁外执行，避免恢复中的协程再次访问事件时死锁。
  for (std::coroutine_handle<> waiter : waiters) {
    ScheduleOnLoop(loop_, waiter);
  }
}

void AsyncEvent::Reset() {
  std::lock_guard<std::mutex> lock(mutex_);
  signaled_ = false;
}

bool AsyncEvent::IsSet() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return signaled_;
}

}  // namespace raftproxy
