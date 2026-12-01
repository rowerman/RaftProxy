#ifndef RAFTPROXY_SERVER_RATE_LIMITER_H_
#define RAFTPROXY_SERVER_RATE_LIMITER_H_

#include <chrono>
#include <cstddef>
#include <functional>
#include <mutex>

namespace raftproxy {

// 线程安全的令牌桶；容量耗尽后按固定速率补充。
class TokenBucketRateLimiter {
 public:
  using Clock = std::chrono::steady_clock;
  using NowFunction = std::function<Clock::time_point()>;

  TokenBucketRateLimiter(
      std::size_t capacity,
      double refill_per_second,
      NowFunction now = Clock::now);

  // 尝试获取一个令牌。
  bool Allow();

  std::size_t capacity() const noexcept { return capacity_; }

 private:
  void RefillLocked(Clock::time_point now);

  const std::size_t capacity_;
  const double refill_per_second_;
  const NowFunction now_;

  std::mutex mutex_;
  double tokens_;
  Clock::time_point last_refill_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_RATE_LIMITER_H_
