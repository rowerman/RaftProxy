#include "raftproxy/txn/txn_coordinator.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "raftproxy/coro/when_all.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/txn/mvcc_codec.h"

namespace raftproxy {
namespace {

struct RegionWrites {
  std::uint64_t region_id = 0;
  std::string routing_key;
  std::vector<TxnWrite> writes;
};

raftkv::Status MapKvFailure(const KvResponse& response) {
  switch (response.status) {
    case KvResponseStatus::kNotFound:
      return raftkv::Status::NotFound(response.message);
    case KvResponseStatus::kNotLeader:
      return raftkv::Status::NotLeader(response.message);
    case KvResponseStatus::kTimeout:
      return raftkv::Status::Timeout(response.message);
    case KvResponseStatus::kInvalidArgument:
      return raftkv::Status::InvalidArgument(response.message);
    case KvResponseStatus::kInternal:
      return raftkv::Status::IOError(response.message);
    case KvResponseStatus::kOk:
      break;
  }
  return raftkv::Status::Corruption("RaftKV 返回了无效业务状态");
}

raftkv::Status AbsorbKvResponse(const StatusOr<KvResponse>& response) {
  if (!response.ok()) {
    return response.status();
  }
  if (response.value().status != KvResponseStatus::kOk) {
    return MapKvFailure(response.value());
  }
  return raftkv::Status::OK();
}

std::string WritePrefix(std::string_view user_key) {
  std::string prefix = "W_";
  prefix.append(user_key);
  prefix.push_back('_');
  return prefix;
}

std::uint64_t NowMillis() {
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch());
  return now.count() <= 0 ? 1 : static_cast<std::uint64_t>(now.count());
}

StatusOr<std::uint64_t> ExpireAt(
    std::uint64_t ttl_ms) {
  const std::uint64_t now = NowMillis();
  if (now > std::numeric_limits<std::uint64_t>::max() - ttl_ms) {
    return raftkv::Status::InvalidArgument(
        "事务 Lock 过期时间溢出");
  }
  return now + ttl_ms;
}

Task<StatusOr<bool>> ResolvePrewriteConflicts(
    TxnCoordinatorBackend* backend,
    TxnLockResolver* resolver,
    const RegionWrites& region,
    std::uint64_t read_ts) {
  if (resolver == nullptr) {
    co_return false;
  }

  bool resolved = false;
  for (const TxnWrite& write : region.writes) {
    StatusOr<std::string> lock_key = EncodeLockKey(write.key);
    if (!lock_key.ok()) {
      co_return lock_key.status();
    }
    StatusOr<KvResponse> response =
        co_await backend->Get(write.key, lock_key.value());
    if (!response.ok()) {
      co_return response.status();
    }
    if (response.value().status == KvResponseStatus::kNotFound) {
      continue;
    }
    if (response.value().status != KvResponseStatus::kOk) {
      co_return MapKvFailure(response.value());
    }

    StatusOr<MvccLockRecord> lock =
        DecodeLockValue(response.value().value);
    if (!lock.ok()) {
      co_return lock.status();
    }
    if (lock.value().start_ts > read_ts) {
      continue;
    }
    const raftkv::Status status = co_await resolver->Resolve(
        write.key, lock.value(), response.value().value, read_ts);
    if (!status.ok()) {
      co_return status;
    }
    resolved = true;
  }
  co_return resolved;
}

Task<raftkv::Status> PrewriteRegion(
    TxnCoordinatorBackend* backend,
    RegionWrites region,
    TxnLockResolver* resolver,
    std::string primary_key,
    std::uint64_t start_ts,
    std::uint64_t ttl_ms) {
  std::vector<KvWriteEntry> physical_writes;
  std::vector<KvCondition> conditions;
  physical_writes.reserve(region.writes.size() * 2);
  conditions.reserve(region.writes.size() * 2);
  StatusOr<std::uint64_t> expire_at = ExpireAt(ttl_ms);
  if (!expire_at.ok()) {
    co_return expire_at.status();
  }

  for (const TxnWrite& write : region.writes) {
    StatusOr<std::string> lock_key = EncodeLockKey(write.key);
    StatusOr<std::string> newer_write_end =
        EncodeWriteKey(write.key, start_ts);
    if (!lock_key.ok()) {
      co_return lock_key.status();
    }
    if (!newer_write_end.ok()) {
      co_return newer_write_end.status();
    }

    MvccLockRecord lock;
    lock.primary_key = primary_key;
    lock.start_ts = start_ts;
    lock.ttl_ms = ttl_ms;
    lock.expire_at_ms = expire_at.value();
    StatusOr<std::string> lock_value = EncodeLockValue(lock);
    if (!lock_value.ok()) {
      co_return lock_value.status();
    }

    KvCondition lock_absent;
    lock_absent.type = KvConditionType::kKeyNotExists;
    lock_absent.key = lock_key.value();
    conditions.push_back(std::move(lock_absent));

    KvCondition no_newer_write;
    no_newer_write.type = KvConditionType::kRangeEmpty;
    no_newer_write.key = WritePrefix(write.key);
    no_newer_write.end_key = newer_write_end.value();
    conditions.push_back(std::move(no_newer_write));

    physical_writes.push_back(KvWriteEntry{
        KvOperation::kPut,
        std::move(lock_key).value(),
        std::move(lock_value).value()});

    if (write.type == TxnWriteType::kPut) {
      StatusOr<std::string> data_key =
          EncodeDataKey(write.key, start_ts);
      if (!data_key.ok()) {
        co_return data_key.status();
      }
      physical_writes.push_back(KvWriteEntry{
          KvOperation::kPut, std::move(data_key).value(),
          write.value});
    }
  }

  const raftkv::Status first_status = co_await backend->AtomicBatch(
      region.routing_key, physical_writes, conditions);
  if (first_status.ok()) {
    co_return first_status;
  }

  StatusOr<bool> resolved = co_await ResolvePrewriteConflicts(
      backend, resolver, region, start_ts);
  if (!resolved.ok()) {
    co_return resolved.status();
  }
  if (!resolved.value()) {
    co_return first_status;
  }
  // 冲突锁清理后沿用原条件重试一次，新的并发锁仍会使本次事务失败。
  co_return co_await backend->AtomicBatch(
      region.routing_key, std::move(physical_writes),
      std::move(conditions));
}

Task<raftkv::Status> CommitKey(
    TxnCoordinatorBackend* backend,
    const TxnWrite& write,
    std::string_view primary_key,
    std::uint64_t start_ts,
    std::uint64_t commit_ts) {
  StatusOr<std::string> lock_key = EncodeLockKey(write.key);
  StatusOr<std::string> write_key =
      EncodeWriteKey(write.key, commit_ts);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }
  if (!write_key.ok()) {
    co_return write_key.status();
  }

  StatusOr<KvResponse> current =
      co_await backend->Get(write.key, lock_key.value());
  if (!current.ok()) {
    co_return current.status();
  }
  if (current.value().status == KvResponseStatus::kNotFound) {
    StatusOr<KvResponse> committed =
        co_await backend->Get(write.key, write_key.value());
    if (!committed.ok()) {
      co_return committed.status();
    }
    if (committed.value().status == KvResponseStatus::kNotFound) {
      co_return raftkv::Status::NotFound("待提交 Lock 不存在");
    }
    if (committed.value().status != KvResponseStatus::kOk) {
      co_return MapKvFailure(committed.value());
    }
    StatusOr<MvccWriteRecord> existing =
        DecodeWriteValue(committed.value().value);
    if (!existing.ok()) {
      co_return existing.status();
    }
    if (existing.value().start_ts != start_ts) {
      co_return raftkv::Status::Corruption(
          "已存在的 Commit 记录属于其他事务");
    }
    co_return raftkv::Status::OK();
  }
  if (current.value().status != KvResponseStatus::kOk) {
    co_return MapKvFailure(current.value());
  }

  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(current.value().value);
  if (!lock.ok()) {
    co_return lock.status();
  }
  if (lock.value().start_ts != start_ts ||
      lock.value().primary_key != primary_key) {
    co_return raftkv::Status::InvalidArgument(
        "提交 Lock 与事务不匹配");
  }

  MvccWriteRecord write_record;
  write_record.start_ts = start_ts;
  write_record.operation =
      write.type == TxnWriteType::kPut
          ? MvccOperation::kPut
          : MvccOperation::kDelete;
  StatusOr<std::string> write_value =
      EncodeWriteValue(write_record);
  if (!write_value.ok()) {
    co_return write_value.status();
  }

  KvCondition owns_lock;
  owns_lock.type = KvConditionType::kKeyEquals;
  owns_lock.key = lock_key.value();
  owns_lock.value = current.value().value;

  std::vector<KvWriteEntry> physical_writes;
  physical_writes.push_back(KvWriteEntry{
      KvOperation::kPut, std::move(write_key).value(),
      std::move(write_value).value()});
  physical_writes.push_back(KvWriteEntry{
      KvOperation::kDelete, std::move(lock_key).value(), {}});
  std::vector<KvCondition> conditions;
  conditions.push_back(std::move(owns_lock));
  co_return co_await backend->AtomicBatch(
      write.key, std::move(physical_writes),
      std::move(conditions));
}

Task<raftkv::Status> RollbackKey(
    TxnCoordinatorBackend* backend,
    std::string_view user_key,
    std::uint64_t start_ts) {
  StatusOr<std::string> lock_key = EncodeLockKey(user_key);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }

  StatusOr<KvResponse> current =
      co_await backend->Get(user_key, lock_key.value());
  if (!current.ok()) {
    co_return current.status();
  }
  if (current.value().status == KvResponseStatus::kNotFound) {
    co_return raftkv::Status::OK();
  }
  if (current.value().status != KvResponseStatus::kOk) {
    co_return MapKvFailure(current.value());
  }

  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(current.value().value);
  if (!lock.ok()) {
    co_return lock.status();
  }
  if (lock.value().start_ts != start_ts) {
    co_return raftkv::Status::OK();
  }

  KvCondition owns_lock;
  owns_lock.type = KvConditionType::kKeyEquals;
  owns_lock.key = lock_key.value();
  owns_lock.value = current.value().value;
  std::vector<KvWriteEntry> writes{
      KvWriteEntry{KvOperation::kDelete,
                   std::move(lock_key).value(), {}}};
  std::vector<KvCondition> conditions{std::move(owns_lock)};
  co_return co_await backend->AtomicBatch(
      user_key, std::move(writes), std::move(conditions));
}

raftkv::Status FirstFailure(
    const std::vector<raftkv::Status>& statuses) {
  for (const raftkv::Status& status : statuses) {
    if (!status.ok()) {
      return status;
    }
  }
  return raftkv::Status::OK();
}

std::vector<std::string> UserKeys(const TxnContext& context) {
  std::vector<std::string> keys;
  for (const TxnWrite& write : context.Writes()) {
    keys.push_back(write.key);
  }
  return keys;
}

}  // namespace

KvTxnBackend::KvTxnBackend(
    RegionCache* region_cache, KvBackendClient* backend)
    : region_cache_(region_cache), backend_(backend) {
  if (region_cache_ == nullptr) {
    throw std::invalid_argument("KvTxnBackend 缺少 RegionCache");
  }
  if (backend_ == nullptr) {
    throw std::invalid_argument("KvTxnBackend 缺少 KV 客户端");
  }
}

Task<StatusOr<KvResponse>> KvTxnBackend::Get(
    std::string_view key) {
  StatusOr<MvccKey> decoded = DecodeMvccKey(key);
  if (!decoded.ok()) {
    co_return decoded.status();
  }
  co_return co_await backend_->ExecuteOnKey(
      decoded.value().user_key, key, KvOperation::kGet);
}

Task<StatusOr<KvScanResult>> KvTxnBackend::Scan(
    std::string_view start_key,
    std::string_view end_key,
    std::size_t limit) {
  StatusOr<MvccKey> decoded = DecodeMvccKey(start_key);
  if (!decoded.ok()) {
    co_return decoded.status();
  }
  co_return co_await backend_->ExecuteScan(
      decoded.value().user_key, start_key, end_key, limit);
}

Task<StatusOr<RegionRoute>> KvTxnBackend::LocateRegion(
    std::string_view user_key) {
  co_return co_await region_cache_->LocateKey(user_key);
}

Task<StatusOr<KvResponse>> KvTxnBackend::Get(
    std::string_view routing_key,
    std::string_view key) {
  co_return co_await backend_->ExecuteOnKey(
      routing_key, key, KvOperation::kGet);
}

Task<raftkv::Status> KvTxnBackend::AtomicBatch(
    std::string_view routing_key,
    std::vector<KvWriteEntry> writes,
    std::vector<KvCondition> conditions) {
  StatusOr<KvResponse> response =
      co_await backend_->ExecuteCheckAndBatchWrite(
          routing_key, std::move(writes), std::move(conditions));
  co_return AbsorbKvResponse(response);
}

Task<StatusOr<KvScanResult>> KvTxnBackend::Scan(
    std::string_view routing_key,
    std::string_view start_key,
    std::string_view end_key,
    std::size_t limit) {
  co_return co_await backend_->ExecuteScan(
      routing_key, start_key, end_key, limit);
}

TxnCoordinator::TxnCoordinator(
    TxnTimestampOracle* timestamp_oracle,
    TxnCoordinatorBackend* backend,
    TxnLockResolver* lock_resolver,
    TxnCoordinatorOptions options)
    : timestamp_oracle_(timestamp_oracle),
      backend_(backend),
      lock_resolver_(lock_resolver),
      options_(options) {
  if (timestamp_oracle_ == nullptr) {
    throw std::invalid_argument("TxnCoordinator 缺少时间戳服务");
  }
  if (backend_ == nullptr) {
    throw std::invalid_argument("TxnCoordinator 缺少事务后端");
  }
  if (lock_resolver_ == nullptr) {
    throw std::invalid_argument("TxnCoordinator 缺少锁解析器");
  }
  if (options_.lock_ttl_ms == 0) {
    throw std::invalid_argument("事务 Lock TTL 不能为 0");
  }
}

Task<raftkv::Status> TxnCoordinator::Prewrite(
    TxnContext* ctx) {
  if (ctx == nullptr || !ctx->active()) {
    co_return raftkv::Status::InvalidArgument(
        "Prewrite 需要活动事务");
  }

  const std::vector<TxnWrite> writes = ctx->Writes();
  if (writes.empty()) {
    co_return raftkv::Status::InvalidArgument(
        "事务写集不能为空");
  }
  if (writes.size() > kMaxTxnWriteKeys) {
    co_return raftkv::Status::InvalidArgument(
        "事务写集超过 512 个 Key");
  }

  const std::string primary_key = writes.front().key;
  std::map<std::uint64_t, RegionWrites> grouped;
  for (const TxnWrite& write : writes) {
    StatusOr<RegionRoute> route =
        co_await backend_->LocateRegion(write.key);
    if (!route.ok()) {
      co_return route.status();
    }
    if (route.value().region_id == 0) {
      co_return raftkv::Status::Corruption(
          "事务路由缺少 Region ID");
    }

    auto [iterator, inserted] = grouped.try_emplace(
        route.value().region_id);
    RegionWrites& region = iterator->second;
    if (inserted) {
      region.region_id = route.value().region_id;
      region.routing_key = write.key;
    }
    region.writes.push_back(write);
  }

  std::vector<Task<raftkv::Status>> tasks;
  tasks.reserve(grouped.size());
  for (auto& [unused, region] : grouped) {
    static_cast<void>(unused);
    tasks.push_back(PrewriteRegion(
        backend_, std::move(region), lock_resolver_, primary_key,
        ctx->start_ts(), options_.lock_ttl_ms));
  }

  std::vector<raftkv::Status> statuses =
      co_await WhenAll(std::move(tasks));
  const raftkv::Status failure = FirstFailure(statuses);
  if (!failure.ok()) {
    co_await RollbackKeysInternal(
        ctx->start_ts(), UserKeys(*ctx));
    co_return failure;
  }
  co_return raftkv::Status::OK();
}

Task<raftkv::Status> TxnCoordinator::Commit(
    TxnContext* ctx) {
  if (ctx == nullptr || !ctx->active()) {
    co_return raftkv::Status::InvalidArgument(
        "Commit 需要活动事务");
  }

  const std::vector<TxnWrite> writes = ctx->Writes();
  if (writes.empty()) {
    co_return raftkv::Status::InvalidArgument(
        "事务写集不能为空");
  }

  StatusOr<std::uint64_t> timestamp =
      co_await timestamp_oracle_->GetTimestamp();
  if (!timestamp.ok()) {
    co_return timestamp.status();
  }
  if (timestamp.value() == 0 ||
      timestamp.value() <= ctx->start_ts()) {
    co_return raftkv::Status::Corruption(
        "commit_ts 必须大于 start_ts");
  }

  const std::string primary_key = writes.front().key;
  raftkv::Status primary_status = co_await CommitKey(
      backend_, writes.front(), primary_key,
      ctx->start_ts(), timestamp.value());
  if (!primary_status.ok()) {
    co_await RollbackKeysInternal(
        ctx->start_ts(), UserKeys(*ctx));
    co_return primary_status;
  }

  // Primary 写入 Write 后事务已经逻辑提交。
  ctx->MarkCommitted();
  std::vector<Task<raftkv::Status>> tasks;
  tasks.reserve(writes.size() - 1);
  for (std::size_t index = 1; index < writes.size(); ++index) {
    tasks.push_back(CommitKey(
        backend_, writes[index], primary_key,
        ctx->start_ts(), timestamp.value()));
  }
  if (!tasks.empty()) {
    static_cast<void>(co_await WhenAll(std::move(tasks)));
  }
  co_return raftkv::Status::OK();
}

Task<raftkv::Status> TxnCoordinator::RollbackKeysInternal(
    std::uint64_t start_ts,
    const std::vector<std::string>& keys) {
  if (start_ts == 0) {
    co_return raftkv::Status::InvalidArgument(
        "回滚时间戳不能为 0");
  }
  if (keys.empty()) {
    co_return raftkv::Status::InvalidArgument(
        "回滚 Key 集合不能为空");
  }

  std::vector<std::string> unique_keys;
  std::unordered_set<std::string> seen;
  for (const std::string& key : keys) {
    if (key.empty()) {
      co_return raftkv::Status::InvalidArgument(
          "回滚 Key 不能为空");
    }
    if (seen.insert(key).second) {
      unique_keys.push_back(key);
    }
  }

  std::vector<Task<raftkv::Status>> tasks;
  tasks.reserve(unique_keys.size());
  for (const std::string& key : unique_keys) {
    tasks.push_back(RollbackKey(backend_, key, start_ts));
  }
  std::vector<raftkv::Status> statuses =
      co_await WhenAll(std::move(tasks));
  co_return FirstFailure(statuses);
}

Task<void> TxnCoordinator::RollbackKeys(
    std::uint64_t start_ts,
    const std::vector<std::string>& keys) {
  static_cast<void>(
      co_await RollbackKeysInternal(start_ts, keys));
}

}  // namespace raftproxy
