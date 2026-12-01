#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <stdexcept>
#include <thread>
#include <vector>

#include "raftproxy/server/rate_limiter.h"

namespace raftproxy {
namespace {

using Clock = TokenBucketRateLimiter::Clock;

TEST(TokenBucketRateLimiterTest, ConsumesAndRefillsTokens) {
  Clock::time_point now{};
  TokenBucketRateLimiter limiter(
      2, 1.0, [&now] { return now; });

  EXPECT_TRUE(limiter.Allow());
  EXPECT_TRUE(limiter.Allow());
  EXPECT_FALSE(limiter.Allow());

  now += std::chrono::milliseconds(500);
  EXPECT_FALSE(limiter.Allow());
  now += std::chrono::milliseconds(500);
  EXPECT_TRUE(limiter.Allow());
  EXPECT_FALSE(limiter.Allow());
}

TEST(TokenBucketRateLimiterTest, CapsRefillAtCapacityAndHandlesClockRollback) {
  Clock::time_point now = Clock::now();
  TokenBucketRateLimiter limiter(
      2, 10.0, [&now] { return now; });
  ASSERT_TRUE(limiter.Allow());
  ASSERT_TRUE(limiter.Allow());
  EXPECT_FALSE(limiter.Allow());

  now += std::chrono::seconds(10);
  EXPECT_TRUE(limiter.Allow());
  EXPECT_TRUE(limiter.Allow());
  EXPECT_FALSE(limiter.Allow());

  now -= std::chrono::seconds(5);
  EXPECT_FALSE(limiter.Allow());
  now += std::chrono::seconds(1);
  EXPECT_TRUE(limiter.Allow());
}

TEST(TokenBucketRateLimiterTest, RejectsInvalidConfiguration) {
  EXPECT_THROW(
      TokenBucketRateLimiter(0, 1.0),
      std::invalid_argument);
  EXPECT_THROW(
      TokenBucketRateLimiter(1, -1.0),
      std::invalid_argument);
  EXPECT_THROW(
      TokenBucketRateLimiter(1, 1.0, {}),
      std::invalid_argument);
}

TEST(TokenBucketRateLimiterTest, ConcurrentAcquireNeverExceedsCapacity) {
  constexpr std::size_t kCapacity = 64;
  constexpr std::size_t kThreadCount = 8;
  TokenBucketRateLimiter limiter(kCapacity, 0.0);
  std::atomic<std::size_t> allowed{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (std::size_t thread = 0; thread < kThreadCount; ++thread) {
    threads.emplace_back([&] {
      for (std::size_t attempt = 0; attempt < 100; ++attempt) {
        if (limiter.Allow()) {
          allowed.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(allowed.load(std::memory_order_relaxed), kCapacity);
}

}  // namespace
}  // namespace raftproxy
