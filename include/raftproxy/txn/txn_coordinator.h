#ifndef RAFTPROXY_TXN_TXN_COORDINATOR_H_
#define RAFTPROXY_TXN_TXN_COORDINATOR_H_

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/storage_client/kv_backend_client.h"
#include "raftproxy/txn/lock_resolver.h"
#include "raftproxy/txn/txn_context.h"

namespace raftproxy {

class KvBackendClient;
class RegionCache;

// 单个事务最多修改的用户 Key 数量。
inline constexpr std::size_t kMaxTxnWriteKeys = 512;

// 2PC 协调配置。
struct TxnCoordinatorOptions {
  std::uint64_t lock_ttl_ms = 3000;
};

// 协调器所需的原子后端能力。
class TxnCoordinatorBackend {
 public:
  virtual ~TxnCoordinatorBackend() = default;

  virtual Task<StatusOr<RegionRoute>> LocateRegion(
      std::string_view user_key) = 0;
  virtual Task<StatusOr<KvResponse>> Get(
      std::string_view routing_key,
      std::string_view key) = 0;
  virtual Task<raftkv::Status> AtomicBatch(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) = 0;
};

// 将事务端口连接到 RegionCache 与 KvBackendClient。
class KvTxnBackend final : public TxnBackend,
                           public TxnCoordinatorBackend,
                           public LockResolverBackend {
 public:
  KvTxnBackend(RegionCache* region_cache,
               KvBackendClient* backend);
  ~KvTxnBackend() override = default;

  KvTxnBackend(const KvTxnBackend&) = delete;
  KvTxnBackend& operator=(const KvTxnBackend&) = delete;

  Task<StatusOr<KvResponse>> Get(
      std::string_view key) override;
  Task<StatusOr<KvScanResult>> Scan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override;

  Task<StatusOr<RegionRoute>> LocateRegion(
      std::string_view user_key) override;
  Task<StatusOr<KvResponse>> Get(
      std::string_view routing_key,
      std::string_view key) override;
  Task<raftkv::Status> AtomicBatch(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) override;
  Task<StatusOr<KvScanResult>> Scan(
      std::string_view routing_key,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override;

 private:
  RegionCache* region_cache_;
  KvBackendClient* backend_;
};

// Percolator 2PC 协调器；实例按事务创建。
class TxnCoordinator {
 public:
  TxnCoordinator(TxnTimestampOracle* timestamp_oracle,
                 TxnCoordinatorBackend* backend,
                 TxnLockResolver* lock_resolver,
                 TxnCoordinatorOptions options = {});
  ~TxnCoordinator() = default;

  TxnCoordinator(const TxnCoordinator&) = delete;
  TxnCoordinator& operator=(const TxnCoordinator&) = delete;

  // 并发抢占全部 Key 的 Lock 并写入待提交 Data。
  Task<raftkv::Status> Prewrite(TxnContext* ctx);

  // 提交 Primary 后并发完成 Secondary。
  Task<raftkv::Status> Commit(TxnContext* ctx);

  // 按 start_ts 幂等清理指定 Key 的本事务 Lock。
  Task<void> RollbackKeys(
      std::uint64_t start_ts,
      const std::vector<std::string>& keys);

 private:
  Task<raftkv::Status> RollbackKeysInternal(
      std::uint64_t start_ts,
      const std::vector<std::string>& keys);

  TxnTimestampOracle* timestamp_oracle_;
  TxnCoordinatorBackend* backend_;
  TxnLockResolver* lock_resolver_;
  TxnCoordinatorOptions options_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_TXN_TXN_COORDINATOR_H_
