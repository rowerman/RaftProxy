#ifndef RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_
#define RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/storage_client/circuit_breaker.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

class RegionCache;

// 单 Key 后端操作。
enum class KvOperation {
  kGet,
  kPut,
  kDelete,
};

// RaftKV 返回的业务结果。
enum class KvResponseStatus {
  kOk,
  kNotFound,
  kNotLeader,
  kTimeout,
  kInternal,
  kInvalidArgument,
};

// 与具体 RPC 响应类型解耦的 KV 结果。
struct KvResponse {
  KvResponseStatus status = KvResponseStatus::kOk;
  std::string value;
  std::string message;
  std::string leader_hint;
};

// 后端连接池、熔断和重试配置。
struct KvBackendClientOptions {
  uint64_t rpc_timeout_ms = 2000;
  uint32_t max_attempts = 4;
  uint64_t initial_backoff_ms = 5;
  uint64_t max_backoff_ms = 200;
  CircuitBreakerOptions circuit_breaker;
};

// RaftKV 单 Key 客户端；实例方法必须在 RegionCache 所属 EventLoop 线程调用。
class KvBackendClient {
 public:
  KvBackendClient(raftkv::EventLoop* loop,
                  RegionCache* region_cache,
                  KvBackendClientOptions options = {});
  ~KvBackendClient();

  KvBackendClient(const KvBackendClient&) = delete;
  KvBackendClient& operator=(const KvBackendClient&) = delete;

  // 按 Key 路由执行 GET、PUT 或 DELETE，并透明处理 NotLeader 与退避重试。
  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view key,
      KvOperation operation,
      std::string_view value = {},
      bool linearizable = true);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_
