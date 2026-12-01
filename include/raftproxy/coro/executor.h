#ifndef RAFTPROXY_CORO_EXECUTOR_H_
#define RAFTPROXY_CORO_EXECUTOR_H_

#include <coroutine>
#include <cstdint>
#include <mutex>
#include <vector>

#include "raftproxy/coro/task.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

// 在 EventLoop 所属线程恢复协程；跨线程调用时先投递任务。
void ScheduleOnLoop(raftkv::EventLoop* loop, std::coroutine_handle<> handle);

// 在指定 EventLoop 上等待 delay_ms 毫秒。
Task<void> AsyncSleep(raftkv::EventLoop* loop, uint64_t delay_ms);

// 线程安全的手动复位事件。
// 等待者的协程帧必须存活到事件通知完成。
class AsyncEvent {
 public:
  explicit AsyncEvent(raftkv::EventLoop* loop);

  ~AsyncEvent() = default;

  AsyncEvent(const AsyncEvent&) = delete;
  AsyncEvent& operator=(const AsyncEvent&) = delete;

  // 等待事件置位；置位后立即完成。
  Task<void> Wait();

  // 置位并唤醒全部当前等待者。
  void Notify();

  // 清除置位状态，后续 Wait 重新进入等待。
  void Reset();

  // 返回当前是否置位。
  bool IsSet() const;

 private:
  class Awaiter;

  raftkv::EventLoop* loop_;
  mutable std::mutex mutex_;
  bool signaled_ = false;
  std::vector<std::coroutine_handle<>> waiters_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_CORO_EXECUTOR_H_
