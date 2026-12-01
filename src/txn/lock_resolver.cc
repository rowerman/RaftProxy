#include "raftproxy/txn/lock_resolver.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace raftproxy {
namespace {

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

std::string WritePrefix(std::string_view primary_key) {
  std::string prefix = "W_";
  prefix.append(primary_key);
  prefix.push_back('_');
  return prefix;
}

std::uint64_t NowMillis() {
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch());
  return now.count() <= 0 ? 1 : static_cast<std::uint64_t>(now.count());
}

bool Expired(const MvccLockRecord& lock) {
  return lock.expire_at_ms != 0 && lock.expire_at_ms <= NowMillis();
}

}  // namespace

LockResolver::LockResolver(
    LockResolverBackend* backend,
    LockResolverOptions options)
    : backend_(backend), options_(options) {
  if (backend_ == nullptr) {
    throw std::invalid_argument("LockResolver 缺少事务后端");
  }
  if (options_.scan_page_size == 0 ||
      options_.scan_page_size > kMaxKvScanLimit) {
    throw std::invalid_argument("LockResolver 扫描页大小无效");
  }
  if (options_.max_scan_pages == 0) {
    throw std::invalid_argument("LockResolver 最大扫描页数不能为 0");
  }
}

Task<raftkv::Status> LockResolver::Resolve(
    std::string_view user_key,
    const MvccLockRecord& lock,
    std::string_view lock_value,
    std::uint64_t read_ts) {
  if (user_key.empty() || lock.primary_key.empty() ||
      lock.start_ts == 0 || lock.ttl_ms == 0 ||
      lock_value.empty() || read_ts == 0) {
    co_return raftkv::Status::InvalidArgument(
        "LockResolver 参数无效");
  }
  if (lock.start_ts > read_ts) {
    co_return raftkv::Status::OK();
  }

  StatusOr<std::optional<CommittedWrite>> committed =
      co_await FindCommittedWrite(lock.primary_key, lock.start_ts);
  if (!committed.ok()) {
    co_return committed.status();
  }
  if (committed.value().has_value()) {
    co_return co_await RollForward(
        user_key, lock, lock_value, *committed.value());
  }

  StatusOr<std::string> primary_lock_key =
      EncodeLockKey(lock.primary_key);
  if (!primary_lock_key.ok()) {
    co_return primary_lock_key.status();
  }
  StatusOr<KvResponse> primary_response =
      co_await backend_->Get(
          lock.primary_key, primary_lock_key.value());
  if (!primary_response.ok()) {
    co_return primary_response.status();
  }
  if (primary_response.value().status == KvResponseStatus::kNotFound) {
    co_return co_await RollBack(user_key, lock_value);
  }
  if (primary_response.value().status != KvResponseStatus::kOk) {
    co_return MapKvFailure(primary_response.value());
  }

  StatusOr<MvccLockRecord> primary_lock =
      DecodeLockValue(primary_response.value().value);
  if (!primary_lock.ok()) {
    co_return primary_lock.status();
  }
  if (primary_lock.value().primary_key != lock.primary_key) {
    co_return raftkv::Status::Corruption(
        "Primary Lock 指向了其他 Primary");
  }
  if (primary_lock.value().start_ts == lock.start_ts &&
      !Expired(primary_lock.value())) {
    co_return raftkv::Status::Timeout(
        "事务锁尚未过期");
  }

  co_return co_await RollBack(user_key, lock_value);
}

Task<StatusOr<std::optional<LockResolver::CommittedWrite>>>
LockResolver::FindCommittedWrite(
    std::string_view primary_key,
    std::uint64_t start_ts) {
  StatusOr<std::string> range_end =
      EncodeWriteKey(primary_key, start_ts);
  if (!range_end.ok()) {
    co_return range_end.status();
  }

  const std::string range_start = WritePrefix(primary_key);
  std::string cursor = range_start;
  for (std::size_t page_number = 0;
       page_number < options_.max_scan_pages; ++page_number) {
    StatusOr<KvScanResult> page = co_await backend_->Scan(
        primary_key, cursor, range_end.value(),
        options_.scan_page_size);
    if (!page.ok()) {
      co_return page.status();
    }
    if (page.value().status != KvResponseStatus::kOk) {
      co_return MapKvFailure(
          KvResponse{page.value().status, {}, page.value().message,
                     page.value().leader_hint});
    }

    for (const KvEntry& entry : page.value().entries) {
      if (entry.key < cursor || entry.key >= range_end.value()) {
        co_return raftkv::Status::Corruption(
            "Primary Write 扫描返回范围外 Key");
      }
      StatusOr<MvccKey> decoded_key = DecodeMvccKey(entry.key);
      if (!decoded_key.ok()) {
        co_return decoded_key.status();
      }
      const MvccKey& key = decoded_key.value();
      if (key.type != MvccRecordType::kWrite ||
          key.user_key != primary_key ||
          key.timestamp <= start_ts) {
        co_return raftkv::Status::Corruption(
            "Primary Write 扫描命中无效记录");
      }

      StatusOr<MvccWriteRecord> decoded_write =
          DecodeWriteValue(entry.value);
      if (!decoded_write.ok()) {
        co_return decoded_write.status();
      }
      if (decoded_write.value().start_ts == start_ts) {
        co_return CommittedWrite{
            key.timestamp, std::move(decoded_write).value()};
      }
    }

    if (!page.value().has_more) {
      co_return std::optional<CommittedWrite>{};
    }
    if (!page.value().next_key.has_value() ||
        *page.value().next_key <= cursor ||
        *page.value().next_key >= range_end.value()) {
      co_return raftkv::Status::Corruption(
          "Primary Write 扫描游标未前进");
    }
    cursor = *page.value().next_key;
  }

  co_return raftkv::Status::Corruption(
      "Primary Write 扫描页数超过上限");
}

Task<raftkv::Status> LockResolver::RollForward(
    std::string_view user_key,
    const MvccLockRecord& lock,
    std::string_view lock_value,
    const CommittedWrite& committed) {
  MvccWriteRecord write_record = committed.record;
  if (user_key != lock.primary_key) {
    StatusOr<std::string> data_key =
        EncodeDataKey(user_key, lock.start_ts);
    if (!data_key.ok()) {
      co_return data_key.status();
    }
    StatusOr<KvResponse> data =
        co_await backend_->Get(user_key, data_key.value());
    if (!data.ok()) {
      co_return data.status();
    }
    if (data.value().status == KvResponseStatus::kNotFound) {
      write_record.operation = MvccOperation::kDelete;
    } else if (data.value().status == KvResponseStatus::kOk) {
      write_record.operation = MvccOperation::kPut;
    } else {
      co_return MapKvFailure(data.value());
    }
  }

  StatusOr<std::string> lock_key = EncodeLockKey(user_key);
  StatusOr<std::string> write_key =
      EncodeWriteKey(user_key, committed.commit_ts);
  StatusOr<std::string> write_value =
      EncodeWriteValue(write_record);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }
  if (!write_key.ok()) {
    co_return write_key.status();
  }
  if (!write_value.ok()) {
    co_return write_value.status();
  }

  KvCondition owns_lock;
  owns_lock.type = KvConditionType::kKeyEquals;
  owns_lock.key = lock_key.value();
  owns_lock.value = lock_value;
  std::vector<KvWriteEntry> writes;
  writes.push_back(KvWriteEntry{
      KvOperation::kPut, std::move(write_key).value(),
      std::move(write_value).value()});
  writes.push_back(KvWriteEntry{
      KvOperation::kDelete, std::move(lock_key).value(), {}});
  std::vector<KvCondition> conditions;
  conditions.push_back(std::move(owns_lock));

  const raftkv::Status status = co_await backend_->AtomicBatch(
      user_key, std::move(writes), std::move(conditions));
  if (status.ok()) {
    co_return status;
  }
  if (status.code() == raftkv::Code::kInvalidArgument) {
    StatusOr<bool> removed = co_await LockRemoved(user_key);
    if (!removed.ok()) {
      co_return status;
    }
    if (removed.value()) {
      co_return raftkv::Status::OK();
    }
  }
  co_return status;
}

Task<raftkv::Status> LockResolver::RollBack(
    std::string_view user_key,
    std::string_view lock_value) {
  StatusOr<std::string> lock_key = EncodeLockKey(user_key);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }

  KvCondition owns_lock;
  owns_lock.type = KvConditionType::kKeyEquals;
  owns_lock.key = lock_key.value();
  owns_lock.value = lock_value;
  std::vector<KvWriteEntry> writes{
      KvWriteEntry{KvOperation::kDelete,
                   std::move(lock_key).value(), {}}};
  std::vector<KvCondition> conditions{std::move(owns_lock)};
  const raftkv::Status status = co_await backend_->AtomicBatch(
      user_key, std::move(writes), std::move(conditions));
  if (status.ok()) {
    co_return status;
  }
  if (status.code() == raftkv::Code::kInvalidArgument) {
    StatusOr<bool> removed = co_await LockRemoved(user_key);
    if (!removed.ok()) {
      co_return status;
    }
    if (removed.value()) {
      co_return raftkv::Status::OK();
    }
  }
  co_return status;
}

Task<StatusOr<bool>> LockResolver::LockRemoved(
    std::string_view user_key) {
  StatusOr<std::string> lock_key = EncodeLockKey(user_key);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }
  StatusOr<KvResponse> response =
      co_await backend_->Get(user_key, lock_key.value());
  if (!response.ok()) {
    co_return response.status();
  }
  if (response.value().status == KvResponseStatus::kNotFound) {
    co_return true;
  }
  if (response.value().status == KvResponseStatus::kOk) {
    co_return false;
  }
  co_return MapKvFailure(response.value());
}

}  // namespace raftproxy
