#include "raftproxy/txn/txn_context.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

namespace raftproxy {
namespace {

constexpr std::string_view kWritePrefix = "W_";
constexpr std::size_t kTimestampSize = sizeof(std::uint64_t);

raftkv::Status FromKvFailure(
    KvResponseStatus status, std::string_view message) {
  switch (status) {
    case KvResponseStatus::kNotFound:
      return raftkv::Status::NotFound(std::string(message));
    case KvResponseStatus::kNotLeader:
      return raftkv::Status::NotLeader(std::string(message));
    case KvResponseStatus::kTimeout:
      return raftkv::Status::Timeout(std::string(message));
    case KvResponseStatus::kInvalidArgument:
      return raftkv::Status::InvalidArgument(std::string(message));
    case KvResponseStatus::kInternal:
      return raftkv::Status::IOError(std::string(message));
    case KvResponseStatus::kOk:
      break;
  }
  return raftkv::Status::Corruption("RaftKV 返回了无效业务状态");
}

std::string WriteRangeEnd(std::string_view user_key) {
  std::string end;
  end.reserve(kWritePrefix.size() + user_key.size() + 1 +
              kTimestampSize + 1);
  end.append(kWritePrefix);
  end.append(user_key);
  end.push_back('_');
  end.append(kTimestampSize, '\xff');
  end.push_back('\0');
  return end;
}

}  // namespace

TxnContext::TxnContext(
    TxnTimestampOracle* timestamp_oracle,
    TxnBackend* backend,
    TxnLockResolver* lock_resolver)
    : timestamp_oracle_(timestamp_oracle),
      backend_(backend),
      lock_resolver_(lock_resolver) {
  if (timestamp_oracle_ == nullptr) {
    throw std::invalid_argument("TxnContext 缺少时间戳服务");
  }
  if (backend_ == nullptr) {
    throw std::invalid_argument("TxnContext 缺少事务后端");
  }
  if (lock_resolver_ == nullptr) {
    throw std::invalid_argument("TxnContext 缺少锁解析器");
  }
}

Task<raftkv::Status> TxnContext::Begin() {
  if (state_ != TxnState::kNotStarted) {
    co_return raftkv::Status::InvalidArgument(
        "事务已经开始或结束");
  }

  StatusOr<std::uint64_t> timestamp =
      co_await timestamp_oracle_->GetTimestamp();
  if (!timestamp.ok()) {
    co_return timestamp.status();
  }
  if (timestamp.value() == 0) {
    co_return raftkv::Status::Corruption(
        "TSO 返回了无效的事务时间戳");
  }

  start_ts_ = timestamp.value();
  state_ = TxnState::kActive;
  co_return raftkv::Status::OK();
}

Task<StatusOr<TxnGetResult>> TxnContext::Get(
    std::string_view key) {
  if (!active()) {
    co_return raftkv::Status::InvalidArgument(
        "事务未处于活动状态");
  }
  if (key.empty()) {
    co_return raftkv::Status::InvalidArgument(
        "事务读取 Key 不能为空");
  }

  auto iterator = writes_.find(key);
  if (iterator != writes_.end()) {
    TxnGetResult local;
    if (iterator->second.type == TxnWriteType::kPut) {
      local.found = true;
      local.value = iterator->second.value;
    }
    co_return local;
  }

  co_return co_await ReadCommitted(key);
}

raftkv::Status TxnContext::Set(
    std::string_view key, std::string_view value) {
  if (!active()) {
    return raftkv::Status::InvalidArgument(
        "事务未处于活动状态");
  }
  if (key.empty()) {
    return raftkv::Status::InvalidArgument(
        "事务写入 Key 不能为空");
  }

  TxnWrite write;
  write.key.assign(key);
  write.type = TxnWriteType::kPut;
  write.value.assign(value);
  writes_.insert_or_assign(write.key, std::move(write));
  return raftkv::Status::OK();
}

raftkv::Status TxnContext::Delete(std::string_view key) {
  if (!active()) {
    return raftkv::Status::InvalidArgument(
        "事务未处于活动状态");
  }
  if (key.empty()) {
    return raftkv::Status::InvalidArgument(
        "事务删除 Key 不能为空");
  }

  TxnWrite write;
  write.key.assign(key);
  write.type = TxnWriteType::kDelete;
  writes_.insert_or_assign(write.key, std::move(write));
  return raftkv::Status::OK();
}

std::vector<TxnWrite> TxnContext::Writes() const {
  std::vector<TxnWrite> writes;
  writes.reserve(writes_.size());
  for (const auto& [unused, write] : writes_) {
    static_cast<void>(unused);
    writes.push_back(write);
  }
  return writes;
}

raftkv::Status TxnContext::MarkCommitted() {
  if (!active()) {
    return raftkv::Status::InvalidArgument(
        "只有活动事务可以标记提交完成");
  }
  state_ = TxnState::kCommitted;
  return raftkv::Status::OK();
}

raftkv::Status TxnContext::MarkRolledBack() {
  if (!active()) {
    return raftkv::Status::InvalidArgument(
        "只有活动事务可以标记回滚完成");
  }
  state_ = TxnState::kRolledBack;
  return raftkv::Status::OK();
}

Task<raftkv::Status> TxnContext::ResolveVisibleLock(
    std::string_view user_key) {
  StatusOr<std::string> lock_key = EncodeLockKey(user_key);
  if (!lock_key.ok()) {
    co_return lock_key.status();
  }

  StatusOr<KvResponse> response =
      co_await backend_->Get(lock_key.value());
  if (!response.ok()) {
    co_return response.status();
  }
  if (response.value().status == KvResponseStatus::kNotFound) {
    co_return raftkv::Status::OK();
  }
  if (response.value().status != KvResponseStatus::kOk) {
    co_return FromKvFailure(
        response.value().status, response.value().message);
  }

  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(response.value().value);
  if (!lock.ok()) {
    co_return lock.status();
  }
  // 开始时间晚于读时间戳的事务不会影响当前快照。
  if (lock.value().start_ts > start_ts_) {
    co_return raftkv::Status::OK();
  }

  co_return co_await lock_resolver_->Resolve(
      user_key, lock.value(), response.value().value, start_ts_);
}

Task<StatusOr<TxnGetResult>> TxnContext::ReadCommitted(
    std::string_view user_key) {
  raftkv::Status lock_status =
      co_await ResolveVisibleLock(user_key);
  if (!lock_status.ok()) {
    co_return lock_status;
  }

  StatusOr<std::string> range_start =
      EncodeWriteKey(user_key, start_ts_);
  if (!range_start.ok()) {
    co_return range_start.status();
  }
  const std::string range_end = WriteRangeEnd(user_key);
  std::string cursor = range_start.value();

  while (cursor < range_end) {
    StatusOr<KvScanResult> page =
        co_await backend_->Scan(cursor, range_end, 1);
    if (!page.ok()) {
      co_return page.status();
    }
    if (page.value().status != KvResponseStatus::kOk) {
      co_return FromKvFailure(
          page.value().status, page.value().message);
    }

    if (!page.value().entries.empty()) {
      const KvEntry& entry = page.value().entries.front();
      if (entry.key < cursor || entry.key >= range_end) {
        co_return raftkv::Status::Corruption(
            "事务 Write 扫描返回范围外 Key");
      }

      StatusOr<MvccKey> decoded =
          DecodeMvccKey(entry.key);
      if (!decoded.ok()) {
        co_return decoded.status();
      }
      if (decoded.value().type != MvccRecordType::kWrite ||
          decoded.value().user_key != user_key ||
          decoded.value().timestamp > start_ts_) {
        co_return raftkv::Status::Corruption(
            "事务扫描命中无效 Write 记录");
      }

      StatusOr<MvccWriteRecord> write =
          DecodeWriteValue(entry.value);
      if (!write.ok()) {
        co_return write.status();
      }
      if (write.value().operation == MvccOperation::kDelete) {
        co_return TxnGetResult{};
      }

      StatusOr<std::string> data_key =
          EncodeDataKey(user_key, write.value().start_ts);
      if (!data_key.ok()) {
        co_return data_key.status();
      }
      StatusOr<KvResponse> data =
          co_await backend_->Get(data_key.value());
      if (!data.ok()) {
        co_return data.status();
      }
      if (data.value().status == KvResponseStatus::kNotFound) {
        co_return raftkv::Status::Corruption(
            "事务 Write 记录缺少对应 Data 版本");
      }
      if (data.value().status != KvResponseStatus::kOk) {
        co_return FromKvFailure(
            data.value().status, data.value().message);
      }

      TxnGetResult result;
      result.found = true;
      result.value = std::move(data).value().value;
      co_return result;
    }

    if (!page.value().next_key.has_value()) {
      co_return TxnGetResult{};
    }
    if (*page.value().next_key <= cursor ||
        *page.value().next_key >= range_end) {
      co_return raftkv::Status::Corruption(
          "事务 Write 扫描游标未前进");
    }
    cursor = *page.value().next_key;
  }

  co_return TxnGetResult{};
}

}  // namespace raftproxy
