#ifndef RAFTPROXY_STORAGE_CLIENT_CIRCUIT_BREAKER_H_
#define RAFTPROXY_STORAGE_CLIENT_CIRCUIT_BREAKER_H_

#include <chrono>
#include <cstdint>
#include <mutex>

namespace raftproxy {

// 熔断器当前状态。
enum class CircuitState {
  kClosed,
  kOpen,
  kHalfOpen,
};

// 三态熔断器配置。
struct CircuitBreakerOptions {
  uint32_t failure_threshold = 5;
  uint64_t open_duration_ms = 1000;
  uint32_t half_open_max_calls = 1;
};

// 线程安全的连续失败熔断器。
class CircuitBreaker {
 public:
  explicit CircuitBreaker(CircuitBreakerOptions options = {});

  // 申请一次调用许可；HalfOpen 下只有有限数量请求会被放行。
  bool AllowRequest();

  // 记录一次成功响应。
  void RecordSuccess();

  // 记录一次超时或连接错误。
  void RecordFailure();

  // 返回当前状态；Open 到期后按 HalfOpen 报告。
  CircuitState state() const;

 private:
  using Clock = std::chrono::steady_clock;

  void OpenLocked(Clock::time_point now);

  CircuitBreakerOptions options_;
  mutable std::mutex mutex_;
  CircuitState state_ = CircuitState::kClosed;
  uint32_t consecutive_failures_ = 0;
  uint32_t half_open_in_flight_ = 0;
  Clock::time_point open_until_{};
};

}  // namespace raftproxy

#endif  // RAFTPROXY_STORAGE_CLIENT_CIRCUIT_BREAKER_H_
