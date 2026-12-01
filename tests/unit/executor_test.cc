#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <future>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "raftkv/net/event_loop.h"
#include "raftproxy/coro/executor.h"
#include "raftproxy/coro/task.h"

namespace raftproxy {
namespace {

using namespace std::chrono_literals;

// 在独立线程中创建、运行并销毁 EventLoop。
class LoopThread {
 public:
  LoopThread() {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> ready_future = ready.get_future();
    thread_ = std::thread([this, &ready] {
      raftkv::EventLoop loop;
      loop_ = &loop;
      thread_id_ = std::this_thread::get_id();
      ready.set_value(&loop);
      loop.Loop();
      finished_.store(true, std::memory_order_release);
    });
    ready_future.wait();
  }

  ~LoopThread() {
    if (thread_.joinable()) {
      if (!finished_.load(std::memory_order_acquire)) {
        loop_->Quit();
      }
      thread_.join();
    }
  }

  raftkv::EventLoop* Get() const { return loop_; }
  std::thread::id ThreadId() const { return thread_id_; }
  void Join() { thread_.join(); }

 private:
  raftkv::EventLoop* loop_ = nullptr;
  std::thread::id thread_id_;
  std::thread thread_;
  std::atomic<bool> finished_{false};
};

// 暴露句柄的惰性协程，用于直接测试 ScheduleOnLoop。
class ManualCoroutine {
 public:
  struct promise_type {
    ManualCoroutine get_return_object() {
      return ManualCoroutine{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() { std::terminate(); }
  };

  explicit ManualCoroutine(std::coroutine_handle<promise_type> handle)
      : handle_(handle) {}

  ManualCoroutine(const ManualCoroutine&) = delete;
  ManualCoroutine& operator=(const ManualCoroutine&) = delete;

  ~ManualCoroutine() {
    if (handle_) {
      handle_.destroy();
    }
  }

  std::coroutine_handle<> Handle() const { return handle_; }

 private:
  std::coroutine_handle<promise_type> handle_;
};

ManualCoroutine ResumeProbe(std::atomic<bool>& resumed,
                            std::atomic<bool>& correct_thread,
                            std::thread::id expected_thread) {
  resumed.store(true, std::memory_order_release);
  correct_thread.store(std::this_thread::get_id() == expected_thread,
                       std::memory_order_release);
  co_return;
}

Task<void> WaitForEvent(AsyncEvent& event,
                        raftkv::EventLoop* loop,
                        std::atomic<bool>& resumed,
                        std::atomic<bool>& correct_thread,
                        std::thread::id expected_thread) {
  co_await event.Wait();
  resumed.store(true, std::memory_order_release);
  correct_thread.store(std::this_thread::get_id() == expected_thread,
                       std::memory_order_release);
  loop->Quit();
}

struct SleepRecord {
  std::chrono::steady_clock::duration elapsed{};
  bool correct_thread = false;
};

Task<void> SleepAndRecord(raftkv::EventLoop* loop,
                          uint64_t delay_ms,
                          std::thread::id expected_thread,
                          SleepRecord* record,
                          std::size_t* completed,
                          std::size_t expected_count) {
  const auto start = std::chrono::steady_clock::now();
  co_await AsyncSleep(loop, delay_ms);
  record->elapsed = std::chrono::steady_clock::now() - start;
  record->correct_thread =
      std::this_thread::get_id() == expected_thread;

  ++*completed;
  if (*completed == expected_count) {
    loop->Quit();
  }
}

TEST(ExecutorTest, ScheduleOnLoopResumesOnLoopThread) {
  LoopThread loop_thread;
  std::atomic<bool> resumed{false};
  std::atomic<bool> correct_thread{false};
  std::atomic<bool> done_before_quit{false};

  ManualCoroutine coroutine = ResumeProbe(
      resumed, correct_thread, loop_thread.ThreadId());
  ScheduleOnLoop(loop_thread.Get(), coroutine.Handle());
  loop_thread.Get()->QueueInLoop([&] {
    done_before_quit.store(coroutine.Handle().done(),
                           std::memory_order_release);
    loop_thread.Get()->Quit();
  });
  loop_thread.Join();

  EXPECT_TRUE(resumed.load(std::memory_order_acquire));
  EXPECT_TRUE(correct_thread.load(std::memory_order_acquire));
  EXPECT_TRUE(done_before_quit.load(std::memory_order_acquire));
}

TEST(ExecutorTest, AsyncEventWakesWaiterFromAnotherThread) {
  LoopThread loop_thread;
  AsyncEvent event(loop_thread.Get());
  std::atomic<bool> started{false};
  std::atomic<bool> resumed{false};
  std::atomic<bool> correct_thread{false};

  Task<void> waiter = WaitForEvent(
      event, loop_thread.Get(), resumed, correct_thread,
      loop_thread.ThreadId());
  loop_thread.Get()->QueueInLoop([&] {
    waiter.Resume();
    started.store(true, std::memory_order_release);
  });

  while (!started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  event.Notify();
  loop_thread.Join();

  EXPECT_TRUE(resumed.load(std::memory_order_acquire));
  EXPECT_TRUE(correct_thread.load(std::memory_order_acquire));
  EXPECT_TRUE(waiter.Done());
  EXPECT_TRUE(event.IsSet());
  event.Reset();
  EXPECT_FALSE(event.IsSet());
}

TEST(ExecutorTest, AsyncSleepWakesFiveHundredCoroutinesInOrderThread) {
  constexpr std::size_t kCoroutineCount = 500;
  LoopThread loop_thread;
  std::vector<SleepRecord> records(kCoroutineCount);
  std::vector<uint64_t> delays(kCoroutineCount);
  std::vector<Task<void>> tasks;
  tasks.reserve(kCoroutineCount);
  std::size_t completed = 0;
  bool timed_out = false;

  for (std::size_t index = 0; index < kCoroutineCount; ++index) {
    delays[index] = 1 + index % 20;
    tasks.push_back(SleepAndRecord(
        loop_thread.Get(), delays[index], loop_thread.ThreadId(),
        &records[index], &completed, kCoroutineCount));
  }

  loop_thread.Get()->RunAfter(5000, [&] {
    timed_out = true;
    loop_thread.Get()->Quit();
  });
  loop_thread.Get()->QueueInLoop([&] {
    for (Task<void>& task : tasks) {
      task.Resume();
    }
  });
  loop_thread.Join();

  ASSERT_FALSE(timed_out);
  ASSERT_EQ(completed, kCoroutineCount);
  for (std::size_t index = 0; index < kCoroutineCount; ++index) {
    EXPECT_TRUE(records[index].correct_thread) << "index=" << index;
    EXPECT_GE(records[index].elapsed,
              std::chrono::milliseconds(delays[index]) - 1ms)
        << "index=" << index;
  }
}

}  // namespace
}  // namespace raftproxy
