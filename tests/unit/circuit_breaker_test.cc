#include <gtest/gtest.h>

#include <chrono>
#include <stdexcept>
#include <thread>

#include "raftproxy/storage_client/circuit_breaker.h"

namespace raftproxy {
namespace {

CircuitBreakerOptions MakeOptions(uint32_t failure_threshold,
                                  uint64_t open_duration_ms = 10,
                                  uint32_t half_open_max_calls = 1) {
  CircuitBreakerOptions options;
  options.failure_threshold = failure_threshold;
  options.open_duration_ms = open_duration_ms;
  options.half_open_max_calls = half_open_max_calls;
  return options;
}

TEST(CircuitBreakerTest, RejectsInvalidOptions) {
  EXPECT_THROW(CircuitBreaker(MakeOptions(0)),
               std::invalid_argument);
  EXPECT_THROW(CircuitBreaker(MakeOptions(1, 0)),
               std::invalid_argument);
  EXPECT_THROW(CircuitBreaker(MakeOptions(1, 10, 0)),
               std::invalid_argument);
}

TEST(CircuitBreakerTest, OpensAfterConsecutiveFailures) {
  CircuitBreaker breaker(MakeOptions(2, 100));
  EXPECT_EQ(breaker.state(), CircuitState::kClosed);
  EXPECT_TRUE(breaker.AllowRequest());

  breaker.RecordFailure();
  EXPECT_EQ(breaker.state(), CircuitState::kClosed);
  EXPECT_TRUE(breaker.AllowRequest());

  breaker.RecordFailure();
  EXPECT_EQ(breaker.state(), CircuitState::kOpen);
  EXPECT_FALSE(breaker.AllowRequest());
}

TEST(CircuitBreakerTest, SuccessResetsClosedFailureCount) {
  CircuitBreaker breaker(MakeOptions(2));
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordFailure();
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordSuccess();
  EXPECT_TRUE(breaker.AllowRequest());

  breaker.RecordFailure();
  EXPECT_EQ(breaker.state(), CircuitState::kClosed);
  breaker.RecordFailure();
  EXPECT_EQ(breaker.state(), CircuitState::kOpen);
}

TEST(CircuitBreakerTest, HalfOpenLimitsProbesAndClosesOnSuccess) {
  CircuitBreaker breaker(MakeOptions(1, 5));
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordFailure();
  ASSERT_EQ(breaker.state(), CircuitState::kOpen);
  EXPECT_FALSE(breaker.AllowRequest());

  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  EXPECT_EQ(breaker.state(), CircuitState::kHalfOpen);
  EXPECT_TRUE(breaker.AllowRequest());
  EXPECT_FALSE(breaker.AllowRequest());

  breaker.RecordSuccess();
  EXPECT_EQ(breaker.state(), CircuitState::kClosed);
  EXPECT_TRUE(breaker.AllowRequest());
}

TEST(CircuitBreakerTest, HalfOpenFailureReopensAndRestartsTimer) {
  CircuitBreaker breaker(MakeOptions(1, 5));
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordFailure();

  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  ASSERT_EQ(breaker.state(), CircuitState::kHalfOpen);
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordFailure();
  EXPECT_EQ(breaker.state(), CircuitState::kOpen);
  EXPECT_FALSE(breaker.AllowRequest());

  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  EXPECT_EQ(breaker.state(), CircuitState::kHalfOpen);
}

TEST(CircuitBreakerTest, LateSuccessDoesNotCloseOpenCircuit) {
  CircuitBreaker breaker(MakeOptions(1, 20));
  EXPECT_TRUE(breaker.AllowRequest());
  breaker.RecordFailure();
  breaker.RecordSuccess();

  EXPECT_EQ(breaker.state(), CircuitState::kOpen);
  EXPECT_FALSE(breaker.AllowRequest());
}

}  // namespace
}  // namespace raftproxy
