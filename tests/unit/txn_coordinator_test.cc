#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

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

void RunTask(Task<void> task) {
  task.Resume();
  if (!task.Done()) {
    throw std::runtime_error("测试任务未完成");
  }
  std::move(task).Result();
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

class NoopLockResolver final : public TxnLockResolver {
 public:
  Task<raftkv::Status> Resolve(
      std::string_view,
      const MvccLockRecord&,
      std::string_view,
      std::uint64_t) override {
    co_return raftkv::Status::OK();
  }
};

struct AtomicCall {
  std::string routing_key;
  std::vector<KvWriteEntry> writes;
  std::vector<KvCondition> conditions;
  raftkv::Status result;
};

class FakeTxnBackend final : public TxnCoordinatorBackend,
                             public TxnBackend {
 public:
  std::map<std::string, std::string> values;
  std::map<std::string, std::uint64_t> regions;
  std::unordered_set<std::string> failing_routes;
  std::string fail_once_routing_key;
  std::string fail_once_write_key;
  std::vector<AtomicCall> calls;

  void SetRegion(std::string key, std::uint64_t region_id) {
    regions.insert_or_assign(std::move(key), region_id);
  }

  Task<StatusOr<RegionRoute>> LocateRegion(
      std::string_view user_key) override {
    RegionRoute route;
    auto iterator = regions.find(std::string(user_key));
    if (iterator == regions.end()) {
      co_return raftkv::Status::NotFound("region not found");
    }
    route.region_id = iterator->second;
    co_return route;
  }

  Task<StatusOr<KvResponse>> Get(
      std::string_view routing_key,
      std::string_view key) override {
    static_cast<void>(routing_key);
    auto iterator = values.find(std::string(key));
    if (iterator == values.end()) {
      KvResponse response;
      response.status = KvResponseStatus::kNotFound;
      co_return response;
    }
    KvResponse response;
    response.value = iterator->second;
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
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override {
    KvScanResult result;
    auto iterator = values.lower_bound(std::string(start_key));
    while (iterator != values.end() &&
           (end_key.empty() || iterator->first < end_key) &&
           result.entries.size() < limit) {
      result.entries.push_back(
          KvEntry{iterator->first, iterator->second});
      ++iterator;
    }
    co_return result;
  }

  Task<raftkv::Status> AtomicBatch(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) override {
    AtomicCall call;
    call.routing_key.assign(routing_key);
    call.writes = writes;
    call.conditions = conditions;

    bool fail_once = false;
    if (!fail_once_write_key.empty() &&
        call.routing_key == fail_once_routing_key) {
      for (const KvWriteEntry& write : writes) {
        if (write.key == fail_once_write_key) {
          fail_once = true;
          break;
        }
      }
    }
    if (fail_once) {
      fail_once_write_key.clear();
      fail_once_routing_key.clear();
      call.result = raftkv::Status::IOError(
          "injected commit failure");
      calls.push_back(std::move(call));
      co_return call.result;
    }
    if (failing_routes.count(call.routing_key) != 0) {
      call.result = raftkv::Status::IOError("injected batch failure");
      calls.push_back(std::move(call));
      co_return raftkv::Status::IOError("injected batch failure");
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

  const std::string* FindValue(std::string_view key) const {
    auto iterator = values.find(std::string(key));
    return iterator == values.end() ? nullptr : &iterator->second;
  }
};

struct TransactionFixture {
  QueueTimestampOracle oracle;
  FakeTxnBackend backend;
  NoopLockResolver resolver;
  TxnContext context;
  TxnCoordinator coordinator;

  TransactionFixture()
      : context(&oracle, &backend, &resolver),
        coordinator(&oracle, &backend, &resolver) {
    backend.SetRegion("a-account", 1);
    backend.SetRegion("m-account", 2);
    backend.SetRegion("z-account", 3);
  }
};

TEST(TxnCoordinatorTest, PrewritesThreeRegionsAndCommitsAtomically) {
  TransactionFixture fixture;
  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  ASSERT_TRUE(fixture.context.Set("a-account", "30").ok());
  ASSERT_TRUE(fixture.context.Set("m-account", "70").ok());
  ASSERT_TRUE(fixture.context.Set("z-account", "0").ok());

  ASSERT_TRUE(
      RunTask(fixture.coordinator.Prewrite(&fixture.context)).ok());
  EXPECT_EQ(fixture.backend.calls.size(), 3U);

  for (const std::string key :
       {"a-account", "m-account", "z-account"}) {
    StatusOr<std::string> lock_key = EncodeLockKey(key);
    ASSERT_TRUE(lock_key.ok());
    EXPECT_NE(fixture.backend.FindValue(lock_key.value()), nullptr);
    StatusOr<std::string> data_key = EncodeDataKey(key, 100);
    ASSERT_TRUE(data_key.ok());
    EXPECT_NE(fixture.backend.FindValue(data_key.value()), nullptr);
  }

  ASSERT_TRUE(
      RunTask(fixture.coordinator.Commit(&fixture.context)).ok());
  EXPECT_EQ(fixture.context.state(), TxnState::kCommitted);
  for (const std::string key :
       {"a-account", "m-account", "z-account"}) {
    StatusOr<std::string> lock_key = EncodeLockKey(key);
    StatusOr<std::string> write_key = EncodeWriteKey(key, 200);
    ASSERT_TRUE(lock_key.ok());
    ASSERT_TRUE(write_key.ok());
    EXPECT_EQ(fixture.backend.FindValue(lock_key.value()), nullptr);
    EXPECT_NE(fixture.backend.FindValue(write_key.value()), nullptr);
  }
}

TEST(TxnCoordinatorTest, PrewriteConflictRollsBackSuccessfulRegions) {
  TransactionFixture fixture;
  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  ASSERT_TRUE(fixture.context.Set("a-account", "1").ok());
  ASSERT_TRUE(fixture.context.Set("m-account", "2").ok());
  ASSERT_TRUE(fixture.context.Set("z-account", "3").ok());

  StatusOr<std::string> newer_write =
      EncodeWriteKey("m-account", 150);
  ASSERT_TRUE(newer_write.ok());
  MvccWriteRecord record;
  record.start_ts = 140;
  record.operation = MvccOperation::kPut;
  StatusOr<std::string> write_value = EncodeWriteValue(record);
  ASSERT_TRUE(write_value.ok());
  fixture.backend.values.emplace(
      newer_write.value(), write_value.value());

  const raftkv::Status status =
      RunTask(fixture.coordinator.Prewrite(&fixture.context));
  EXPECT_EQ(status.code(), raftkv::Code::kInvalidArgument);
  for (const std::string key :
       {"a-account", "m-account", "z-account"}) {
    StatusOr<std::string> lock_key = EncodeLockKey(key);
    ASSERT_TRUE(lock_key.ok());
    EXPECT_EQ(fixture.backend.FindValue(lock_key.value()), nullptr);
  }
}

TEST(TxnCoordinatorTest, SecondaryFailureDoesNotUndoPrimaryCommit) {
  TransactionFixture fixture;
  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  ASSERT_TRUE(fixture.context.Set("a-account", "1").ok());
  ASSERT_TRUE(fixture.context.Set("m-account", "2").ok());
  ASSERT_TRUE(fixture.context.Set("z-account", "3").ok());
  ASSERT_TRUE(
      RunTask(fixture.coordinator.Prewrite(&fixture.context)).ok());

  fixture.backend.failing_routes.insert("m-account");
  ASSERT_TRUE(
      RunTask(fixture.coordinator.Commit(&fixture.context)).ok());
  EXPECT_EQ(fixture.context.state(), TxnState::kCommitted);

  StatusOr<std::string> primary_write =
      EncodeWriteKey("a-account", 200);
  StatusOr<std::string> primary_lock =
      EncodeLockKey("a-account");
  StatusOr<std::string> secondary_lock =
      EncodeLockKey("m-account");
  ASSERT_TRUE(primary_write.ok());
  ASSERT_TRUE(primary_lock.ok());
  ASSERT_TRUE(secondary_lock.ok());
  EXPECT_NE(fixture.backend.FindValue(primary_write.value()), nullptr);
  EXPECT_EQ(fixture.backend.FindValue(primary_lock.value()), nullptr);
  EXPECT_NE(fixture.backend.FindValue(secondary_lock.value()), nullptr);
}

TEST(TxnCoordinatorTest, PrimaryCommitFailureRollsBackAllLocks) {
  TransactionFixture fixture;
  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  ASSERT_TRUE(fixture.context.Set("a-account", "1").ok());
  ASSERT_TRUE(fixture.context.Set("m-account", "2").ok());
  ASSERT_TRUE(fixture.context.Set("z-account", "3").ok());
  ASSERT_TRUE(
      RunTask(fixture.coordinator.Prewrite(&fixture.context)).ok());

  StatusOr<std::string> primary_write =
      EncodeWriteKey("a-account", 200);
  ASSERT_TRUE(primary_write.ok());
  fixture.backend.fail_once_routing_key = "a-account";
  fixture.backend.fail_once_write_key = primary_write.value();
  const raftkv::Status status =
      RunTask(fixture.coordinator.Commit(&fixture.context));
  EXPECT_EQ(status.code(), raftkv::Code::kIOError);
  EXPECT_EQ(fixture.context.state(), TxnState::kActive);
  for (const std::string key :
       {"a-account", "m-account", "z-account"}) {
    StatusOr<std::string> lock_key = EncodeLockKey(key);
    ASSERT_TRUE(lock_key.ok());
    EXPECT_EQ(fixture.backend.FindValue(lock_key.value()), nullptr);
  }
}

TEST(TxnCoordinatorTest, RollbackDoesNotDeleteAnotherTransactionsLock) {
  TransactionFixture fixture;
  MvccLockRecord lock;
  lock.primary_key = "L_other";
  lock.start_ts = 999;
  lock.ttl_ms = 3000;
  lock.expire_at_ms = 3999;
  StatusOr<std::string> lock_value = EncodeLockValue(lock);
  StatusOr<std::string> lock_key = EncodeLockKey("a-account");
  ASSERT_TRUE(lock_value.ok());
  ASSERT_TRUE(lock_key.ok());
  fixture.backend.values.emplace(
      lock_key.value(), lock_value.value());

  RunTask(fixture.coordinator.RollbackKeys(
      100, {"a-account", "a-account"}));
  EXPECT_NE(fixture.backend.FindValue(lock_key.value()), nullptr);
}

TEST(TxnCoordinatorTest, RejectsInvalidLifecycleAndBatches) {
  TransactionFixture fixture;
  EXPECT_THROW(TxnCoordinator(
                   nullptr, &fixture.backend, &fixture.resolver),
               std::invalid_argument);
  EXPECT_THROW(TxnCoordinator(
                   &fixture.oracle, nullptr, &fixture.resolver),
               std::invalid_argument);
  EXPECT_THROW(TxnCoordinator(
                   &fixture.oracle, &fixture.backend, nullptr),
               std::invalid_argument);
  TxnCoordinatorOptions invalid_options;
  invalid_options.lock_ttl_ms = 0;
  EXPECT_THROW(
      TxnCoordinator(
          &fixture.oracle, &fixture.backend, &fixture.resolver,
          invalid_options),
      std::invalid_argument);

  const raftkv::Status not_started =
      RunTask(fixture.coordinator.Prewrite(&fixture.context));
  EXPECT_EQ(not_started.code(), raftkv::Code::kInvalidArgument);
  const raftkv::Status commit_not_started =
      RunTask(fixture.coordinator.Commit(&fixture.context));
  EXPECT_EQ(commit_not_started.code(), raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  for (std::size_t index = 0; index < kMaxTxnWriteKeys + 1; ++index) {
    ASSERT_TRUE(fixture.context.Set(
        "bulk-" + std::to_string(index), "value").ok());
  }
  const raftkv::Status too_many =
      RunTask(fixture.coordinator.Prewrite(&fixture.context));
  EXPECT_EQ(too_many.code(), raftkv::Code::kInvalidArgument);
  EXPECT_TRUE(fixture.backend.calls.empty());

  TransactionFixture empty_fixture;
  ASSERT_TRUE(RunTask(empty_fixture.context.Begin()).ok());
  const raftkv::Status empty =
      RunTask(empty_fixture.coordinator.Prewrite(
          &empty_fixture.context));
  EXPECT_EQ(empty.code(), raftkv::Code::kInvalidArgument);
  const raftkv::Status empty_commit =
      RunTask(empty_fixture.coordinator.Commit(
          &empty_fixture.context));
  EXPECT_EQ(empty_commit.code(), raftkv::Code::kInvalidArgument);
  RunTask(empty_fixture.coordinator.RollbackKeys(0, {"key"}));
  RunTask(empty_fixture.coordinator.RollbackKeys(1, {}));
  EXPECT_TRUE(empty_fixture.backend.calls.empty());
}

TEST(TxnCoordinatorTest, RejectsInvalidTimestampsAndRouting) {
  TransactionFixture fixture;
  ASSERT_TRUE(RunTask(fixture.context.Begin()).ok());
  ASSERT_TRUE(fixture.context.Set("a-account", "1").ok());
  fixture.backend.regions.clear();
  const raftkv::Status no_region =
      RunTask(fixture.coordinator.Prewrite(&fixture.context));
  EXPECT_EQ(no_region.code(), raftkv::Code::kNotFound);

  fixture.backend.SetRegion("a-account", 1);
  fixture.oracle.timestamps.assign({100, 100});
  fixture.oracle.next_index = 0;
  ASSERT_TRUE(
      RunTask(fixture.coordinator.Prewrite(&fixture.context)).ok());
  const raftkv::Status bad_commit =
      RunTask(fixture.coordinator.Commit(&fixture.context));
  EXPECT_EQ(bad_commit.code(), raftkv::Code::kCorruption);
}

}  // namespace
}  // namespace raftproxy
