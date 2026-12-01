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
// 单次条件批量写的最大条件数。
inline constexpr std::size_t kMaxKvWriteConditions = 2048;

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

// 条件批量写的校验类型。
enum class KvConditionType {
  kKeyNotExists,
  kKeyEquals,
  kRangeEmpty,
};

// 写集执行前必须满足的条件。
struct KvCondition {
  KvConditionType type = KvConditionType::kKeyNotExists;
  std::string key;
  std::string end_key;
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

// RaftKV 单 Key、Scan 与单 Region 原子批量写客户端。
class KvBackendClient {
 public:
  KvBackendClient(raftkv::EventLoop* loop,
                  RegionCache* region_cache,
                  KvBackendClientOptions options = {});
  ~KvBackendClient();

  KvBackendClient(const KvBackendClient&) = delete;
  KvBackendClient& operator=(const KvBackendClient&) = delete;

  // 物理 Key 同时作为路由 Key。
  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view key,
      KvOperation operation,
      std::string_view value = {},
      bool linearizable = true);

  // routing_key 决定 Store，key 决定实际读写位置。
  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view routing_key,
      std::string_view key,
      KvOperation operation,
      std::string_view value = {},
      bool linearizable = true);

  // 将同属一个 Region 的 Put/Delete 作为一次 Raft Proposal 提交。
  Task<StatusOr<KvResponse>> ExecuteBatchWrite(
      std::vector<KvWriteEntry> writes);

  // 条件全部成立后，将写集作为一次 Raft Proposal 提交。
  Task<StatusOr<KvResponse>> ExecuteCheckAndBatchWrite(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions);

  // 物理 Scan 起点同时作为路由 Key。
  Task<StatusOr<KvScanResult>> ExecuteScan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit);

  // routing_key 决定 Store，扫描范围仍使用物理 Key。
  Task<StatusOr<KvScanResult>> ExecuteScan(
      std::string_view routing_key,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_STORAGE_CLIENT_KV_BACKEND_CLIENT_H_
