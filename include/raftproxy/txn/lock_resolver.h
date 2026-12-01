#ifndef RAFTPROXY_TXN_LOCK_RESOLVER_H_
#define RAFTPROXY_TXN_LOCK_RESOLVER_H_

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/storage_client/kv_backend_client.h"
#include "raftproxy/txn/mvcc_codec.h"
#include "raftproxy/txn/txn_context.h"

namespace raftproxy {

// 锁解析所需的后端原语；routing_key 使用对应的逻辑用户 Key。
class LockResolverBackend {
 public:
  virtual ~LockResolverBackend() = default;

  virtual Task<StatusOr<KvResponse>> Get(
      std::string_view routing_key,
      std::string_view key) = 0;
  virtual Task<StatusOr<KvScanResult>> Scan(
      std::string_view routing_key,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) = 0;
  virtual Task<raftkv::Status> AtomicBatch(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) = 0;
};

// 悬挂锁恢复配置。
struct LockResolverOptions {
  std::size_t scan_page_size = 64;
  std::size_t max_scan_pages = 256;
};

// 根据 Primary 状态补提交或回滚悬挂锁。
class LockResolver final : public TxnLockResolver {
 public:
  explicit LockResolver(
      LockResolverBackend* backend,
      LockResolverOptions options = {});
  ~LockResolver() override = default;

  LockResolver(const LockResolver&) = delete;
  LockResolver& operator=(const LockResolver&) = delete;

  Task<raftkv::Status> Resolve(
      std::string_view user_key,
      const MvccLockRecord& lock,
      std::string_view lock_value,
      std::uint64_t read_ts) override;

 private:
  struct CommittedWrite {
    std::uint64_t commit_ts = 0;
    MvccWriteRecord record;
  };

  Task<StatusOr<std::optional<CommittedWrite>>> FindCommittedWrite(
      std::string_view primary_key,
      std::uint64_t start_ts);
  Task<raftkv::Status> RollForward(
      std::string_view user_key,
      const MvccLockRecord& lock,
      std::string_view lock_value,
      const CommittedWrite& committed);
  Task<raftkv::Status> RollBack(
      std::string_view user_key,
      std::string_view lock_value);
  Task<StatusOr<bool>> LockRemoved(std::string_view user_key);

  LockResolverBackend* backend_;
  LockResolverOptions options_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_TXN_LOCK_RESOLVER_H_
