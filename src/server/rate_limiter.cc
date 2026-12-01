#include "raftproxy/server/rate_limiter.h"

#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <utility>

namespace raftproxy {

TokenBucketRateLimiter::TokenBucketRateLimiter(
    std::size_t capacity,
    double refill_per_second,
    NowFunction now)
    : capacity_(capacity),
      refill_per_second_(refill_per_second),
      now_(std::move(now)),
      tokens_(static_cast<double>(capacity)) {
  if (capacity_ == 0) {
    throw std::invalid_argument("令牌桶容量不能为 0");
  }
  if (!std::isfinite(refill_per_second_) ||
      refill_per_second_ < 0.0) {
    throw std::invalid_argument("令牌桶补充速率无效");
  }
  if (!now_) {
    throw std::invalid_argument("令牌桶时钟不能为空");
  }
  last_refill_ = now_();
}

void TokenBucketRateLimiter::RefillLocked(Clock::time_point now) {
  if (now < last_refill_) {
    last_refill_ = now;
    return;
  }
  if (now == last_refill_) {
    return;
  }

  const double elapsed_seconds =
      std::chrono::duration<double>(now - last_refill_).count();
  tokens_ = std::min(
      static_cast<double>(capacity_),
      tokens_ + elapsed_seconds * refill_per_second_);
  last_refill_ = now;
}

bool TokenBucketRateLimiter::Allow() {
  std::lock_guard<std::mutex> lock(mutex_);
  RefillLocked(now_());
  if (tokens_ < 1.0) {
    return false;
  }
  tokens_ -= 1.0;
  return true;
}

}  // namespace raftproxy
