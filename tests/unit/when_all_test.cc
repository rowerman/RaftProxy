#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "raftkv/net/event_loop.h"
#include "raftproxy/coro/executor.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/coro/when_all.h"

namespace raftproxy {
namespace {

using namespace std::chrono_literals;

static_assert(Awaitable<std::suspend_always>);
static_assert(!Awaitable<int>);

class LoopThread {
 public:
  LoopThread() {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> ready_future = ready.get_future();
    thread_ = std::thread([this, &ready] {
      raftkv::EventLoop loop;
      loop_ = &loop;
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
  void Join() { thread_.join(); }

 private:
  raftkv::EventLoop* loop_ = nullptr;
  std::thread thread_;
  std::atomic<bool> finished_{false};
};

Task<int> DelayValue(raftkv::EventLoop* loop,
                     uint64_t delay_ms,
                     int value) {
  co_await AsyncSleep(loop, delay_ms);
  co_return value;
}

Task<void> DriveWhenAll(raftkv::EventLoop* loop,
                        Task<std::vector<int>> all,
                        std::vector<int>& result,
                        std::chrono::steady_clock::duration& elapsed) {
  const auto start = std::chrono::steady_clock::now();
  result = co_await std::move(all);
  elapsed = std::chrono::steady_clock::now() - start;
  loop->Quit();
}

Task<int> ThrowValue(int value) {
  throw std::runtime_error("when_all failure");
  co_return value;
}

Task<std::unique_ptr<int>> ReturnPointer(int value) {
  co_return std::make_unique<int>(value);
}

TEST(WhenAllTest, RunsTasksConcurrentlyAndPreservesOrder) {
  constexpr std::size_t kTaskCount = 10;
  LoopThread loop_thread;
  std::vector<Task<int>> tasks;
  tasks.reserve(kTaskCount);

  for (std::size_t index = 0; index < kTaskCount; ++index) {
    const uint64_t delay_ms =
        static_cast<uint64_t>((kTaskCount - index) * 5);
    tasks.push_back(DelayValue(
        loop_thread.Get(), delay_ms, static_cast<int>(index) * 100));
  }

  std::vector<int> result;
  std::chrono::steady_clock::duration elapsed{};
  bool timed_out = false;
  Task<void> driver = DriveWhenAll(
      loop_thread.Get(), WhenAll(std::move(tasks)), result, elapsed);
  loop_thread.Get()->RunAfter(3000, [&] {
    timed_out = true;
    loop_thread.Get()->Quit();
  });
  loop_thread.Get()->QueueInLoop([&] { driver.Resume(); });
  loop_thread.Join();

  ASSERT_FALSE(timed_out);
  ASSERT_EQ(result.size(), kTaskCount);
  for (std::size_t index = 0; index < kTaskCount; ++index) {
    EXPECT_EQ(result[index], static_cast<int>(index) * 100);
  }
  EXPECT_GE(elapsed, 49ms);
  EXPECT_LT(elapsed, 150ms);
}

TEST(WhenAllTest, EmptyInputReturnsEmptyResult) {
  std::vector<Task<int>> tasks;
  Task<std::vector<int>> all = WhenAll(std::move(tasks));

  all.Resume();

  ASSERT_TRUE(all.Done());
  EXPECT_TRUE(std::move(all).Result().empty());
}

TEST(WhenAllTest, PropagatesFirstExceptionAfterAllTasksFinish) {
  std::vector<Task<int>> tasks;
  tasks.push_back(ThrowValue(1));
  tasks.push_back(ThrowValue(2));

  Task<std::vector<int>> all = WhenAll(std::move(tasks));
  all.Resume();

  ASSERT_TRUE(all.Done());
  EXPECT_THROW(std::move(all).Result(), std::runtime_error);
}

TEST(WhenAllTest, SupportsMoveOnlyResultValues) {
  std::vector<Task<std::unique_ptr<int>>> tasks;
  tasks.push_back(ReturnPointer(11));
  tasks.push_back(ReturnPointer(22));

  Task<std::vector<std::unique_ptr<int>>> all =
      WhenAll(std::move(tasks));
  all.Resume();

  ASSERT_TRUE(all.Done());
  std::vector<std::unique_ptr<int>> result = std::move(all).Result();
  ASSERT_EQ(result.size(), 2U);
  ASSERT_NE(result[0], nullptr);
  ASSERT_NE(result[1], nullptr);
  EXPECT_EQ(*result[0], 11);
  EXPECT_EQ(*result[1], 22);
}

}  // namespace
}  // namespace raftproxy
