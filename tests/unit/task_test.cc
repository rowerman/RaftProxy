#include <gtest/gtest.h>

#include <cstddef>
#include <coroutine>
#include <memory>
#include <stdexcept>
#include <utility>

#include "raftproxy/coro/task.h"

namespace raftproxy {
namespace {

// 只用于直接启动顶层协程，使 Task 的对称转移分支被执行。
class EagerTask {
 public:
  struct promise_type {
    EagerTask get_return_object() {
      return EagerTask{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_never initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() { std::terminate(); }
  };

  explicit EagerTask(std::coroutine_handle<promise_type> handle)
      : handle_(handle) {}

  EagerTask(const EagerTask&) = delete;
  EagerTask& operator=(const EagerTask&) = delete;

  ~EagerTask() {
    if (handle_) {
      handle_.destroy();
    }
  }

 private:
  std::coroutine_handle<promise_type> handle_;
};

Task<int> ReturnAfterEntry(bool& entered, int value) {
  entered = true;
  co_return value;
}

Task<std::unique_ptr<int>> ReturnMoveOnly(int value) {
  co_return std::make_unique<int>(value);
}

Task<void> MarkFinished(bool& finished) {
  finished = true;
  co_return;
}

Task<int> ThrowValue() {
  throw std::runtime_error("child failure");
  co_return 0;
}

Task<void> PropagateException() {
  const int unused = co_await ThrowValue();
  static_cast<void>(unused);
  co_return;
}

Task<std::size_t> CountDown(std::size_t depth) {
  if (depth == 0) {
    co_return 0;
  }
  const std::size_t remaining = co_await CountDown(depth - 1);
  co_return remaining + 1;
}

EagerTask DriveTask(Task<int> task, int& result) {
  result = co_await std::move(task);
  co_return;
}

TEST(TaskTest, StartsLazilyAndReturnsValue) {
  bool entered = false;
  Task<int> task = ReturnAfterEntry(entered, 42);

  EXPECT_FALSE(entered);
  EXPECT_FALSE(task.Done());

  task.Resume();

  EXPECT_TRUE(entered);
  EXPECT_TRUE(task.Done());
  EXPECT_EQ(std::move(task).Result(), 42);
}

TEST(TaskTest, SupportsVoidAndMoveOnlyResults) {
  bool finished = false;
  Task<void> void_task = MarkFinished(finished);
  void_task.Resume();
  ASSERT_TRUE(void_task.Done());
  std::move(void_task).Result();
  EXPECT_TRUE(finished);

  Task<std::unique_ptr<int>> value_task = ReturnMoveOnly(7);
  value_task.Resume();
  ASSERT_TRUE(value_task.Done());
  std::unique_ptr<int> value = std::move(value_task).Result();
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, 7);
}

TEST(TaskTest, PropagatesChildException) {
  Task<void> task = PropagateException();
  task.Resume();

  ASSERT_TRUE(task.Done());
  EXPECT_THROW(std::move(task).Result(), std::runtime_error);
}

TEST(TaskTest, SupportsMoveConstructionAndAssignment) {
  bool first_entered = false;
  bool replaced_entered = false;
  Task<int> first = ReturnAfterEntry(first_entered, 11);
  Task<int> second = ReturnAfterEntry(replaced_entered, 22);

  Task<int> moved(std::move(first));
  second = std::move(moved);
  EXPECT_FALSE(first_entered);
  EXPECT_FALSE(replaced_entered);
  second.Resume();

  ASSERT_TRUE(second.Done());
  EXPECT_EQ(std::move(second).Result(), 11);
}

TEST(TaskTest, UsesSymmetricTransferOutsideResumeDriver) {
  bool entered = false;
  int result = 0;
  EagerTask driver = DriveTask(ReturnAfterEntry(entered, 33), result);

  EXPECT_TRUE(entered);
  EXPECT_EQ(result, 33);
}

TEST(TaskTest, SymmetricTransferHandlesOneHundredThousandLevels) {
  constexpr std::size_t kDepth = 100000;
  Task<std::size_t> task = CountDown(kDepth);

  task.Resume();

  ASSERT_TRUE(task.Done());
  EXPECT_EQ(std::move(task).Result(), kDepth);
}

}  // namespace
}  // namespace raftproxy
