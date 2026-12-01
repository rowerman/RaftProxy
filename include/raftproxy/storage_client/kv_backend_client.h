#ifndef RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_
#define RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/storage_client/circuit_breaker.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

class RegionCache;

// RaftKV 单次 Scan RPC 的最大条数。
inline constexpr std::size_t kMaxKvScanLimit = 10000;
// 单次 BatchWrite 的最大操作数，与 RaftKV 服务端保持一致。
inline constexpr std::size_t kMaxKvBatchWriteEntries = 1024;

// 单 Key 后端操作。
enum class KvOperation {
  kGet,
  kPut,
  kDelete,
};

// BatchWrite 中的一条写操作。
struct KvWriteEntry {
  KvOperation operation = KvOperation::kPut;
  std::string key;
  std::string value;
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

// Scan 返回的键值对。
struct KvEntry {
  std::string key;
  std::string value;
};

// 当前 Region 的 Scan 结果；next_key 为空表示已到末尾。
struct KvScanResult {
  KvResponseStatus status = KvResponseStatus::kOk;
  std::vector<KvEntry> entries;
  bool has_more = false;
  std::optional<std::string> next_key;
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

// RaftKV 单 Key、Scan 与单 Region BatchWrite 客户端。
class KvBackendClient {
 public:
  KvBackendClient(raftkv::EventLoop* loop,
                  RegionCache* region_cache,
                  KvBackendClientOptions options = {});
  ~KvBackendClient();

  KvBackendClient(const KvBackendClient&) = delete;
  KvBackendClient& operator=(const KvBackendClient&) = delete;

  // 按 Key 路由执行 GET、PUT 或 DELETE。
  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view key,
      KvOperation operation,
      std::string_view value = {},
      bool linearizable = true);

  // 将同属一个 Region 的 Put/Delete 作为一次 Raft Proposal 提交。
  Task<StatusOr<KvResponse>> ExecuteBatchWrite(
      std::vector<KvWriteEntry> writes);

  // 扫描 start_key 所在 Region，返回下一页起点。
  Task<StatusOr<KvScanResult>> ExecuteScan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_
