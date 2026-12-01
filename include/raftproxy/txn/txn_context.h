#ifndef RAFTPROXY_TXN_TXN_CONTEXT_H_
#define RAFTPROXY_TXN_TXN_CONTEXT_H_

#include <cstddef>
#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/storage_client/kv_backend_client.h"
#include "raftproxy/txn/mvcc_codec.h"

namespace raftproxy {

// 事务上下文生命周期。
enum class TxnState {
  kNotStarted,
  kActive,
  kCommitted,
  kRolledBack,
};

// 事务读取结果；found=false 表示 Key 不存在。
struct TxnGetResult {
  bool found = false;
  std::string value;
};

// 本地写缓冲中的操作。
enum class TxnWriteType {
  kPut,
  kDelete,
};

// 按用户 Key 字典序排列的一条本地写入。
struct TxnWrite {
  std::string key;
  TxnWriteType type = TxnWriteType::kPut;
  std::string value;
};

// 为事务提供单调递增的开始时间戳。
class TxnTimestampOracle {
 public:
  virtual ~TxnTimestampOracle() = default;

  virtual Task<StatusOr<std::uint64_t>> GetTimestamp() = 0;
};

// 事务读取所需的线性一致 Get 与有序 Scan。
class TxnBackend {
 public:
  virtual ~TxnBackend() = default;

  virtual Task<StatusOr<KvResponse>> Get(
      std::string_view key) = 0;
  virtual Task<StatusOr<KvScanResult>> Scan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) = 0;
};

// 处理读路径或 Prewrite 遇到的悬挂锁；具体实现由 LockResolver 提供。
class TxnLockResolver {
 public:
  virtual ~TxnLockResolver() = default;

  virtual Task<raftkv::Status> Resolve(
      std::string_view user_key,
      const MvccLockRecord& lock,
      std::string_view lock_value,
      std::uint64_t read_ts) = 0;
};

// 单会话事务上下文；实例由所属协程独占，不提供内部并发保护。
class TxnContext {
 public:
  TxnContext(TxnTimestampOracle* timestamp_oracle,
             TxnBackend* backend,
             TxnLockResolver* lock_resolver);
  ~TxnContext() = default;

  TxnContext(const TxnContext&) = delete;
  TxnContext& operator=(const TxnContext&) = delete;

  // 获取 start_ts 并进入活动状态。
  Task<raftkv::Status> Begin();

  // 读取事务自己的写入，未命中时执行快照读。
  Task<StatusOr<TxnGetResult>> Get(std::string_view key);

  // 将 Put/Delete 写入本地缓冲。
  raftkv::Status Set(
      std::string_view key, std::string_view value);
  raftkv::Status Delete(std::string_view key);

  // 返回按 Key 字典序排列的当前写集。
  std::vector<TxnWrite> Writes() const;

  std::uint64_t start_ts() const noexcept { return start_ts_; }
  TxnState state() const noexcept { return state_; }
  bool active() const noexcept { return state_ == TxnState::kActive; }

  // 由 TxnCoordinator 在持久化提交或回滚完成后调用。
  raftkv::Status MarkCommitted();
  raftkv::Status MarkRolledBack();

 private:
  Task<raftkv::Status> ResolveVisibleLock(
      std::string_view user_key);
  Task<StatusOr<TxnGetResult>> ReadCommitted(
      std::string_view user_key);

  TxnTimestampOracle* timestamp_oracle_;
  TxnBackend* backend_;
  TxnLockResolver* lock_resolver_;
  TxnState state_ = TxnState::kNotStarted;
  std::uint64_t start_ts_ = 0;
  std::map<std::string, TxnWrite, std::less<>> writes_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_TXN_TXN_CONTEXT_H_
