#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "raftproxy/txn/lock_resolver.h"
#include "raftproxy/txn/mvcc_codec.h"
#include "raftproxy/txn/txn_context.h"
#include "raftproxy/txn/txn_coordinator.h"

namespace raftproxy {
namespace {

template <typename T>
T RunTask(Task<T> task) {
  task.Resume();
  if (!task.Done()) {
    throw std::runtime_error("测试任务未完成");
  }
  return std::move(task).Result();
}

class QueueTimestampOracle final : public TxnTimestampOracle {
 public:
  std::vector<std::uint64_t> timestamps{100, 200};
  std::size_t next_index = 0;

  Task<StatusOr<std::uint64_t>> GetTimestamp() override {
    if (next_index >= timestamps.size()) {
      co_return raftkv::Status::Corruption("TSO queue exhausted");
    }
    co_return timestamps[next_index++];
  }
};

struct AtomicCall {
  std::string routing_key;
  std::vector<KvWriteEntry> writes;
  std::vector<KvCondition> conditions;
  raftkv::Status result;
};

void AppendUint64BigEndian(
    std::uint64_t value, std::string* output) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    output->push_back(
        static_cast<char>((value >> shift) & 0xffU));
  }
}

class FakeLockBackend final : public TxnBackend,
                              public TxnCoordinatorBackend,
                              public LockResolverBackend {
 public:
  std::map<std::string, std::string> values;
  std::map<std::string, std::uint64_t> regions;
  std::vector<AtomicCall> calls;
  std::size_t scan_limit_override = 0;
  bool fail_next_atomic = false;
  bool resolve_before_next_atomic = false;
  std::string concurrent_write_key;
  std::string concurrent_write_value;

  void SetRegion(std::string key, std::uint64_t region_id) {
    regions.insert_or_assign(std::move(key), region_id);
  }

  void StoreCommitted(std::string_view user_key,
                      std::uint64_t start_ts,
                      std::uint64_t commit_ts,
                      MvccOperation operation,
                      std::string_view value = {}) {
    StatusOr<std::string> write_key =
        EncodeWriteKey(user_key, commit_ts);
    if (!write_key.ok()) {
      throw std::runtime_error(write_key.status().ToString());
    }
    MvccWriteRecord record;
    record.start_ts = start_ts;
    record.operation = operation;
    StatusOr<std::string> write_value = EncodeWriteValue(record);
    if (!write_value.ok()) {
      throw std::runtime_error(write_value.status().ToString());
    }
    values.insert_or_assign(
        std::move(write_key).value(), std::move(write_value).value());
    if (operation == MvccOperation::kPut) {
      StoreData(user_key, start_ts, value);
    }
  }

  void StoreData(std::string_view user_key,
                 std::uint64_t start_ts,
                 std::string_view value) {
    StatusOr<std::string> data_key =
        EncodeDataKey(user_key, start_ts);
    if (!data_key.ok()) {
      throw std::runtime_error(data_key.status().ToString());
    }
    values.insert_or_assign(
        std::move(data_key).value(), std::string(value));
  }

  std::string StoreLock(std::string_view user_key,
                        std::string_view primary_key,
                        std::uint64_t start_ts,
                        std::uint64_t expire_at_ms) {
    MvccLockRecord record;
    record.primary_key.assign(primary_key);
    record.start_ts = start_ts;
    record.ttl_ms = 3000;
    record.expire_at_ms = expire_at_ms;
    StatusOr<std::string> encoded = EncodeLockValue(record);
    if (!encoded.ok()) {
      throw std::runtime_error(encoded.status().ToString());
    }
    StatusOr<std::string> key = EncodeLockKey(user_key);
    if (!key.ok()) {
      throw std::runtime_error(key.status().ToString());
    }
    values.insert_or_assign(key.value(), encoded.value());
    return encoded.value();
  }

  const std::string* Find(std::string_view key) const {
    auto iterator = values.find(std::string(key));
    return iterator == values.end() ? nullptr : &iterator->second;
  }

  Task<StatusOr<RegionRoute>> LocateRegion(
      std::string_view user_key) override {
    auto iterator = regions.find(std::string(user_key));
    if (iterator == regions.end()) {
      co_return raftkv::Status::NotFound("region not found");
    }
    RegionRoute route;
    route.region_id = iterator->second;
    co_return route;
  }

  Task<StatusOr<KvResponse>> Get(
      std::string_view routing_key,
      std::string_view key) override {
    static_cast<void>(routing_key);
    KvResponse response;
    const std::string* value = Find(key);
    if (value == nullptr) {
      response.status = KvResponseStatus::kNotFound;
      co_return response;
    }
    response.value = *value;
    co_return response;
  }

  Task<StatusOr<KvResponse>> Get(
      std::string_view key) override {
    StatusOr<MvccKey> decoded = DecodeMvccKey(key);
    if (!decoded.ok()) {
      co_return decoded.status();
    }
    co_return co_await Get(decoded.value().user_key, key);
  }

  Task<StatusOr<KvScanResult>> Scan(
      std::string_view routing_key,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override {
    static_cast<void>(routing_key);
    const std::size_t page_limit =
        scan_limit_override == 0 ? limit : scan_limit_override;
    KvScanResult result;
    auto iterator = values.lower_bound(std::string(start_key));
    while (iterator != values.end() &&
           (end_key.empty() || iterator->first < end_key) &&
           result.entries.size() < page_limit) {
      result.entries.push_back(
          KvEntry{iterator->first, iterator->second});
      ++iterator;
    }
    if (iterator != values.end() &&
        (end_key.empty() || iterator->first < end_key)) {
      result.has_more = true;
      result.next_key = iterator->first;
    }
    co_return result;
  }

  Task<StatusOr<KvScanResult>> Scan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override {
    StatusOr<MvccKey> decoded = DecodeMvccKey(start_key);
    if (!decoded.ok()) {
      co_return decoded.status();
    }
    co_return co_await Scan(
        decoded.value().user_key, start_key, end_key, limit);
  }

  Task<raftkv::Status> AtomicBatch(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) override {
    AtomicCall call;
    call.routing_key.assign(routing_key);
    call.writes = writes;
    call.conditions = conditions;

    if (fail_next_atomic) {
      fail_next_atomic = false;
      call.result = raftkv::Status::IOError("injected atomic failure");
      calls.push_back(std::move(call));
      co_return call.result;
    }
    if (resolve_before_next_atomic) {
      resolve_before_next_atomic = false;
      if (!concurrent_write_key.empty()) {
        values.insert_or_assign(
            concurrent_write_key, concurrent_write_value);
      }
      for (const KvCondition& condition : conditions) {
        if (condition.type == KvConditionType::kKeyEquals) {
          values.erase(condition.key);
        }
      }
    }

    for (const KvCondition& condition : conditions) {
      auto iterator = values.find(condition.key);
      switch (condition.type) {
        case KvConditionType::kKeyNotExists:
          if (iterator != values.end()) {
            call.result = raftkv::Status::InvalidArgument(
                "key exists");
            calls.push_back(std::move(call));
            co_return call.result;
          }
          break;
        case KvConditionType::kKeyEquals:
          if (iterator == values.end() ||
              iterator->second != condition.value) {
            call.result = raftkv::Status::InvalidArgument(
                "key mismatch");
            calls.push_back(std::move(call));
            co_return call.result;
          }
          break;
        case KvConditionType::kRangeEmpty: {
          iterator = values.lower_bound(condition.key);
          if (iterator != values.end() &&
              iterator->first < condition.end_key) {
            call.result = raftkv::Status::InvalidArgument(
                "range not empty");
            calls.push_back(std::move(call));
            co_return call.result;
          }
          break;
        }
      }
    }

    for (const KvWriteEntry& write : writes) {
      if (write.operation == KvOperation::kPut) {
        values.insert_or_assign(write.key, write.value);
      } else {
        values.erase(write.key);
      }
    }
    call.result = raftkv::Status::OK();
    calls.push_back(std::move(call));
    co_return raftkv::Status::OK();
  }
};

struct StaleTransaction {
  std::string primary_lock_value;
  std::string secondary_lock_value;
  MvccLockRecord secondary_lock;
};

StaleTransaction PrepareStaleTransaction(
    FakeLockBackend& backend,
    std::uint64_t expire_at_ms) {
  backend.StoreCommitted(
      "primary", 100, 150, MvccOperation::kPut, "new-primary");
  backend.StoreData("secondary", 100, "new-secondary");
  StaleTransaction transaction;
  transaction.primary_lock_value = backend.StoreLock(
      "primary", "primary", 100, expire_at_ms);
  transaction.secondary_lock_value = backend.StoreLock(
      "secondary", "primary", 100, expire_at_ms);
  StatusOr<std::string> secondary_key = EncodeLockKey("secondary");
  if (!secondary_key.ok()) {
    throw std::runtime_error(secondary_key.status().ToString());
  }
  const std::string* secondary_value =
      backend.Find(secondary_key.value());
  if (secondary_value == nullptr) {
    throw std::runtime_error("secondary lock is missing");
  }
  StatusOr<MvccLockRecord> decoded =
      DecodeLockValue(*secondary_value);
  if (!decoded.ok()) {
    throw std::runtime_error(decoded.status().ToString());
  }
  transaction.secondary_lock = std::move(decoded).value();
  return transaction;
}

TEST(LockResolverTest, RollsForwardCommittedSecondaryLock) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  StaleTransaction transaction =
      PrepareStaleTransaction(backend, 100000);

  const raftkv::Status status = RunTask(resolver.Resolve(
      "secondary", transaction.secondary_lock,
      transaction.secondary_lock_value, 200));
  EXPECT_TRUE(status.ok());

  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  StatusOr<std::string> write_key =
      EncodeWriteKey("secondary", 150);
  ASSERT_TRUE(lock_key.ok());
  ASSERT_TRUE(write_key.ok());
  EXPECT_EQ(backend.Find(lock_key.value()), nullptr);
  const std::string* value = backend.Find(write_key.value());
  ASSERT_NE(value, nullptr);
  StatusOr<MvccWriteRecord> decoded = DecodeWriteValue(*value);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded.value().start_ts, 100U);
  EXPECT_EQ(decoded.value().operation, MvccOperation::kPut);
}

TEST(LockResolverTest, TxnContextReadsNewValueAfterResolvingLock) {
  FakeLockBackend backend;
  QueueTimestampOracle oracle;
  oracle.timestamps = {200};
  LockResolver resolver(&backend);
  TxnContext context(&oracle, &backend, &resolver);
  backend.StoreCommitted(
      "secondary", 50, 60, MvccOperation::kPut, "old-secondary");
  StaleTransaction transaction =
      PrepareStaleTransaction(backend, 150);

  ASSERT_TRUE(RunTask(context.Begin()).ok());
  StatusOr<TxnGetResult> result =
      RunTask(context.Get("secondary"));
  ASSERT_TRUE(result.ok());
  EXPECT_TRUE(result.value().found);
  EXPECT_EQ(result.value().value, "new-secondary");

  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  EXPECT_EQ(backend.Find(lock_key.value()), nullptr);
}

TEST(LockResolverTest, RollsBackExpiredUncommittedSecondary) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  backend.StoreCommitted(
      "secondary", 50, 60, MvccOperation::kPut, "old-secondary");
  backend.StoreData("secondary", 100, "uncommitted-secondary");
  const std::string raw_lock =
      backend.StoreLock("secondary", "primary", 100, 1);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  const raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200));
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(backend.Find(lock_key.value()), nullptr);
}

TEST(LockResolverTest, LeavesUnexpiredActiveTransactionLock) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  backend.StoreData("secondary", 100, "pending");
  const std::string raw_lock =
      backend.StoreLock(
          "secondary", "primary", 100,
          std::numeric_limits<std::uint64_t>::max());
  backend.StoreLock(
      "primary", "primary", 100,
      std::numeric_limits<std::uint64_t>::max());
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  const raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200));
  EXPECT_EQ(status.code(), raftkv::Code::kTimeout);
  EXPECT_NE(backend.Find(lock_key.value()), nullptr);
}

TEST(LockResolverTest, DoesNotRollBackLegacyActiveLock) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  std::string legacy;
  legacy.push_back(static_cast<char>(1));
  AppendUint64BigEndian(100, &legacy);
  AppendUint64BigEndian(3000, &legacy);
  legacy.append("primary");
  StatusOr<std::string> secondary_key = EncodeLockKey("secondary");
  StatusOr<std::string> primary_key = EncodeLockKey("primary");
  ASSERT_TRUE(secondary_key.ok());
  ASSERT_TRUE(primary_key.ok());
  backend.values[secondary_key.value()] = legacy;
  backend.values[primary_key.value()] = legacy;
  StatusOr<MvccLockRecord> lock = DecodeLockValue(legacy);
  ASSERT_TRUE(lock.ok());

  const raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock.value(), legacy, 200));
  EXPECT_EQ(status.code(), raftkv::Code::kTimeout);
  EXPECT_NE(backend.Find(secondary_key.value()), nullptr);
}

TEST(LockResolverTest, RollsBackWhenPrimaryLockWasAlreadyRemoved) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  backend.StoreData("secondary", 100, "pending");
  const std::string raw_lock =
      backend.StoreLock("secondary", "primary", 100, 100000);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  const raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200));
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(backend.Find(lock_key.value()), nullptr);
}

TEST(LockResolverTest, RollForwardInfersDeleteFromMissingData) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  backend.StoreCommitted(
      "primary", 100, 150, MvccOperation::kDelete);
  const std::string raw_lock =
      backend.StoreLock("secondary", "primary", 100, 100000);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  ASSERT_TRUE(RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200)).ok());
  StatusOr<std::string> write_key =
      EncodeWriteKey("secondary", 150);
  ASSERT_TRUE(write_key.ok());
  const std::string* value = backend.Find(write_key.value());
  ASSERT_NE(value, nullptr);
  StatusOr<MvccWriteRecord> write = DecodeWriteValue(*value);
  ASSERT_TRUE(write.ok());
  EXPECT_EQ(write.value().operation, MvccOperation::kDelete);
}

TEST(LockResolverTest, ScansPagesUntilMatchingPrimaryWrite) {
  FakeLockBackend backend;
  LockResolverOptions options;
  options.scan_page_size = 1;
  LockResolver resolver(&backend, options);
  backend.StoreCommitted(
      "primary", 180, 190, MvccOperation::kPut, "newer");
  backend.StoreCommitted(
      "primary", 100, 150, MvccOperation::kPut, "target");
  backend.StoreData("secondary", 100, "pending");
  const std::string raw_lock =
      backend.StoreLock("secondary", "primary", 100, 100000);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  ASSERT_TRUE(RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200)).ok());
  StatusOr<std::string> write_key =
      EncodeWriteKey("secondary", 150);
  ASSERT_TRUE(write_key.ok());
  EXPECT_NE(backend.Find(write_key.value()), nullptr);
}

TEST(LockResolverTest, RejectsWriteScanOverPageLimit) {
  FakeLockBackend backend;
  LockResolverOptions options;
  options.scan_page_size = 1;
  options.max_scan_pages = 1;
  LockResolver resolver(&backend, options);
  backend.StoreCommitted(
      "primary", 180, 190, MvccOperation::kPut, "newer");
  backend.StoreCommitted(
      "primary", 100, 150, MvccOperation::kPut, "target");
  backend.StoreData("secondary", 100, "pending");
  const std::string raw_lock =
      backend.StoreLock("secondary", "primary", 100, 100000);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  StatusOr<MvccLockRecord> lock =
      DecodeLockValue(*backend.Find(lock_key.value()));
  ASSERT_TRUE(lock.ok());

  const raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock.value(), raw_lock, 200));
  EXPECT_EQ(status.code(), raftkv::Code::kCorruption);
}

TEST(LockResolverTest, ConvergesWhenConcurrentResolverRemovedLock) {
  FakeLockBackend backend;
  LockResolver resolver(&backend);
  StaleTransaction transaction =
      PrepareStaleTransaction(backend, 100000);
  StatusOr<std::string> write_key =
      EncodeWriteKey("secondary", 150);
  MvccWriteRecord write_record;
  write_record.start_ts = 100;
  write_record.operation = MvccOperation::kPut;
  StatusOr<std::string> write_value = EncodeWriteValue(write_record);
  ASSERT_TRUE(write_key.ok());
  ASSERT_TRUE(write_value.ok());
  backend.resolve_before_next_atomic = true;
  backend.concurrent_write_key = write_key.value();
  backend.concurrent_write_value = write_value.value();

  const raftkv::Status status = RunTask(resolver.Resolve(
      "secondary", transaction.secondary_lock,
      transaction.secondary_lock_value, 200));
  EXPECT_TRUE(status.ok());
  EXPECT_NE(backend.Find(write_key.value()), nullptr);
}

TEST(LockResolverTest, PrewriteResolvesExpiredLockAndRetries) {
  FakeLockBackend backend;
  QueueTimestampOracle oracle;
  LockResolver resolver(&backend);
  TxnContext context(&oracle, &backend, &resolver);
  TxnCoordinator coordinator(&oracle, &backend, &resolver);
  backend.SetRegion("secondary", 1);
  backend.StoreCommitted(
      "secondary", 50, 60, MvccOperation::kPut, "old");
  backend.StoreLock("secondary", "secondary", 90, 1);

  ASSERT_TRUE(RunTask(context.Begin()).ok());
  ASSERT_TRUE(context.Set("secondary", "new").ok());
  const raftkv::Status status =
      RunTask(coordinator.Prewrite(&context));
  EXPECT_TRUE(status.ok());
  ASSERT_EQ(backend.calls.size(), 3U);
  EXPECT_FALSE(backend.calls.front().result.ok());
  EXPECT_TRUE(backend.calls[1].result.ok());
  EXPECT_TRUE(backend.calls[2].result.ok());
}

TEST(LockResolverTest, ActivePrewriteConflictIsNotRolledBack) {
  FakeLockBackend backend;
  QueueTimestampOracle oracle;
  LockResolver resolver(&backend);
  TxnContext context(&oracle, &backend, &resolver);
  TxnCoordinator coordinator(&oracle, &backend, &resolver);
  backend.SetRegion("secondary", 1);
  backend.StoreLock(
      "secondary", "primary", 90,
      std::numeric_limits<std::uint64_t>::max());
  backend.StoreLock(
      "primary", "primary", 90,
      std::numeric_limits<std::uint64_t>::max());

  ASSERT_TRUE(RunTask(context.Begin()).ok());
  ASSERT_TRUE(context.Set("secondary", "new").ok());
  const raftkv::Status status =
      RunTask(coordinator.Prewrite(&context));
  EXPECT_EQ(status.code(), raftkv::Code::kTimeout);
  StatusOr<std::string> lock_key = EncodeLockKey("secondary");
  ASSERT_TRUE(lock_key.ok());
  EXPECT_NE(backend.Find(lock_key.value()), nullptr);
}

TEST(LockResolverTest, RejectsInvalidInputsAndCorruption) {
  EXPECT_THROW(LockResolver(nullptr), std::invalid_argument);
  LockResolverOptions invalid_options;
  invalid_options.scan_page_size = 0;
  FakeLockBackend backend;
  EXPECT_THROW(
      LockResolver(&backend, invalid_options),
      std::invalid_argument);
  invalid_options.scan_page_size = 1;
  invalid_options.max_scan_pages = 0;
  EXPECT_THROW(
      LockResolver(&backend, invalid_options),
      std::invalid_argument);

  LockResolver resolver(&backend);
  MvccLockRecord lock;
  lock.primary_key = "primary";
  lock.start_ts = 100;
  lock.ttl_ms = 3000;
  lock.expire_at_ms = 100000;
  raftkv::Status status = RunTask(
      resolver.Resolve("secondary", lock, "", 200));
  EXPECT_EQ(status.code(), raftkv::Code::kInvalidArgument);

  backend.StoreData("secondary", 100, "pending");
  const std::string raw_lock =
      backend.StoreLock(
          "secondary", "primary", 100,
          std::numeric_limits<std::uint64_t>::max());
  backend.StoreCommitted(
      "primary", 100, 150, MvccOperation::kPut, "value");
  StatusOr<std::string> primary_write =
      EncodeWriteKey("primary", 150);
  ASSERT_TRUE(primary_write.ok());
  backend.values[primary_write.value()] = "broken";
  status = RunTask(
      resolver.Resolve("secondary", lock, raw_lock, 200));
  EXPECT_EQ(status.code(), raftkv::Code::kCorruption);
}

}  // namespace
}  // namespace raftproxy
