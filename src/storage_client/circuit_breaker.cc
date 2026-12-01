#include "raftproxy/storage_client/circuit_breaker.h"

#include <stdexcept>
#include <utility>

namespace raftproxy {

CircuitBreaker::CircuitBreaker(CircuitBreakerOptions options)
    : options_(std::move(options)) {
  if (options_.failure_threshold == 0) {
    throw std::invalid_argument("熔断失败阈值不能为 0");
  }
  if (options_.open_duration_ms == 0) {
    throw std::invalid_argument("熔断恢复时间不能为 0");
  }
  if (options_.half_open_max_calls == 0) {
    throw std::invalid_argument("半开探测请求数不能为 0");
  }
}

bool CircuitBreaker::AllowRequest() {
  std::lock_guard<std::mutex> lock(mutex_);
  const Clock::time_point now = Clock::now();

  if (state_ == CircuitState::kOpen) {
    if (now < open_until_) {
      return false;
    }
    state_ = CircuitState::kHalfOpen;
    half_open_in_flight_ = 0;
  }

  if (state_ == CircuitState::kHalfOpen) {
    if (half_open_in_flight_ >= options_.half_open_max_calls) {
      return false;
    }
    ++half_open_in_flight_;
  }
  return true;
}

void CircuitBreaker::RecordSuccess() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (state_ == CircuitState::kHalfOpen) {
    state_ = CircuitState::kClosed;
    consecutive_failures_ = 0;
    half_open_in_flight_ = 0;
    open_until_ = {};
    return;
  }

  // 熔断打开后到达的迟到成功响应不能直接关闭熔断。
  if (state_ == CircuitState::kClosed) {
    consecutive_failures_ = 0;
  }
}

void CircuitBreaker::RecordFailure() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (state_ == CircuitState::kOpen) {
    return;
  }

  const Clock::time_point now = Clock::now();
  if (state_ == CircuitState::kHalfOpen) {
    if (half_open_in_flight_ > 0) {
      --half_open_in_flight_;
    }
    OpenLocked(now);
    return;
  }

  ++consecutive_failures_;
  if (consecutive_failures_ >= options_.failure_threshold) {
    OpenLocked(now);
  }
}

CircuitState CircuitBreaker::state() const {
  std::lock_guard<std::mutex> lock(mutex_);
  if (state_ == CircuitState::kOpen &&
      Clock::now() >= open_until_) {
    return CircuitState::kHalfOpen;
  }
  return state_;
}

void CircuitBreaker::OpenLocked(Clock::time_point now) {
  state_ = CircuitState::kOpen;
  consecutive_failures_ = options_.failure_threshold;
  half_open_in_flight_ = 0;
  open_until_ =
      now + std::chrono::milliseconds(options_.open_duration_ms);
}

}  // namespace raftproxy
