#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "raftproxy/txn/mvcc_codec.h"
#include "raftproxy/txn/txn_context.h"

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

class FakeTimestampOracle final : public TxnTimestampOracle {
 public:
  std::uint64_t timestamp = 100;
  std::size_t call_count = 0;
  std::optional<raftkv::Status> failure;

  Task<StatusOr<std::uint64_t>> GetTimestamp() override {
    ++call_count;
    if (failure.has_value()) {
      co_return *failure;
    }
    co_return timestamp;
  }
};

struct ScanCall {
  std::string start_key;
  std::string end_key;
  std::size_t limit = 0;
};

class FakeBackend final : public TxnBackend {
 public:
  std::map<std::string, std::string> values;
  std::vector<std::string> get_keys;
  std::vector<ScanCall> scans;
  std::optional<raftkv::Status> get_failure;
  std::optional<raftkv::Status> scan_failure;
  std::optional<KvResponseStatus> get_business_failure;
  std::size_t scan_page_limit = 0;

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
    MvccWriteRecord write_record;
    write_record.start_ts = start_ts;
    write_record.operation = operation;
    StatusOr<std::string> write_value =
        EncodeWriteValue(write_record);
    if (!write_value.ok()) {
      throw std::runtime_error(write_value.status().ToString());
    }
    values.insert_or_assign(
        std::move(write_key).value(),
        std::move(write_value).value());

    if (operation == MvccOperation::kPut) {
      StatusOr<std::string> data_key =
          EncodeDataKey(user_key, start_ts);
      if (!data_key.ok()) {
        throw std::runtime_error(data_key.status().ToString());
      }
      values.insert_or_assign(
          std::move(data_key).value(), std::string(value));
    }
  }

  void StoreWriteOnly(std::string_view user_key,
                      std::uint64_t start_ts,
                      std::uint64_t commit_ts) {
    StoreCommitted(
        user_key, start_ts, commit_ts, MvccOperation::kDelete);
  }

  void StoreLock(std::string_view user_key,
                 std::string_view primary_key,
                 std::uint64_t start_ts) {
    StatusOr<std::string> key = EncodeLockKey(user_key);
    if (!key.ok()) {
      throw std::runtime_error(key.status().ToString());
    }
    MvccLockRecord record;
    record.primary_key.assign(primary_key);
    record.start_ts = start_ts;
    record.ttl_ms = 3000;
    record.expire_at_ms = start_ts + 3000;
    StatusOr<std::string> value = EncodeLockValue(record);
    if (!value.ok()) {
      throw std::runtime_error(value.status().ToString());
    }
    values.insert_or_assign(
        std::move(key).value(), std::move(value).value());
  }

  Task<StatusOr<KvResponse>> Get(
      std::string_view key) override {
    get_keys.emplace_back(key);
    if (get_failure.has_value()) {
      co_return *get_failure;
    }

    KvResponse response;
    if (get_business_failure.has_value()) {
      response.status = *get_business_failure;
      response.message = "fake get failure";
      co_return response;
    }

    auto iterator = values.find(std::string(key));
    if (iterator == values.end()) {
      response.status = KvResponseStatus::kNotFound;
      co_return response;
    }
    response.value = iterator->second;
    co_return response;
  }

  Task<StatusOr<KvScanResult>> Scan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) override {
    scans.push_back(
        ScanCall{std::string(start_key), std::string(end_key), limit});
    if (scan_failure.has_value()) {
      co_return *scan_failure;
    }

    KvScanResult result;
    auto iterator = values.lower_bound(std::string(start_key));
    const std::size_t page_limit =
        scan_page_limit == 0 ? limit : scan_page_limit;
    while (iterator != values.end() &&
           (end_key.empty() || iterator->first < end_key) &&
           result.entries.size() < page_limit) {
      result.entries.push_back(KvEntry{iterator->first, iterator->second});
      ++iterator;
    }
    if (iterator != values.end() &&
        (end_key.empty() || iterator->first < end_key)) {
      result.has_more = true;
      result.next_key = std::string(iterator->first);
    }
    co_return result;
  }
};

class FakeLockResolver final : public TxnLockResolver {
 public:
  raftkv::Status result = raftkv::Status::OK();
  std::size_t call_count = 0;
  std::string user_key;
  MvccLockRecord lock;
  std::string lock_value;
  std::uint64_t read_ts = 0;

  Task<raftkv::Status> Resolve(
      std::string_view key,
      const MvccLockRecord& lock_record,
      std::string_view encoded_lock,
      std::uint64_t timestamp) override {
    ++call_count;
    user_key.assign(key);
    lock = lock_record;
    lock_value.assign(encoded_lock);
    read_ts = timestamp;
    co_return result;
  }
};

TEST(TxnContextTest, BeginRequestsTimestampAndStartsOnlyOnce) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);

  EXPECT_EQ(context.state(), TxnState::kNotStarted);
  EXPECT_FALSE(context.active());
  EXPECT_TRUE(RunTask(context.Begin()).ok());
  EXPECT_EQ(context.state(), TxnState::kActive);
  EXPECT_TRUE(context.active());
  EXPECT_EQ(context.start_ts(), 100U);
  EXPECT_EQ(oracle.call_count, 1U);

  const raftkv::Status repeated = RunTask(context.Begin());
  EXPECT_EQ(repeated.code(), raftkv::Code::kInvalidArgument);
  EXPECT_EQ(oracle.call_count, 1U);
}

TEST(TxnContextTest, LocalWritesProvideReadYourOwnWrites) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());

  ASSERT_TRUE(context.Set("key", "first").ok());
  StatusOr<TxnGetResult> result = RunTask(context.Get("key"));
  ASSERT_TRUE(result.ok());
  EXPECT_TRUE(result.value().found);
  EXPECT_EQ(result.value().value, "first");
  EXPECT_TRUE(backend.get_keys.empty());

  ASSERT_TRUE(context.Set("key", "second").ok());
  result = RunTask(context.Get("key"));
  ASSERT_TRUE(result.ok());
  EXPECT_EQ(result.value().value, "second");

  ASSERT_TRUE(context.Set("empty", "").ok());
  result = RunTask(context.Get("empty"));
  ASSERT_TRUE(result.ok());
  EXPECT_TRUE(result.value().found);
  EXPECT_TRUE(result.value().value.empty());

  ASSERT_TRUE(context.Delete("key").ok());
  result = RunTask(context.Get("key"));
  ASSERT_TRUE(result.ok());
  EXPECT_FALSE(result.value().found);
  EXPECT_TRUE(backend.get_keys.empty());
}

TEST(TxnContextTest, ReadsNewestVersionVisibleAtStartTimestamp) {
  FakeTimestampOracle oracle;
  oracle.timestamp = 100;
  FakeBackend backend;
  FakeLockResolver resolver;
  backend.StoreCommitted(
      "account", 70, 80, MvccOperation::kPut, "old");
  backend.StoreCommitted(
      "account", 110, 120, MvccOperation::kPut, "new");

  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());
  StatusOr<TxnGetResult> result =
      RunTask(context.Get("account"));

  ASSERT_TRUE(result.ok());
  EXPECT_TRUE(result.value().found);
  EXPECT_EQ(result.value().value, "old");
  ASSERT_EQ(backend.scans.size(), 1U);
  StatusOr<std::string> expected_start =
      EncodeWriteKey("account", 100);
  ASSERT_TRUE(expected_start.ok());
  EXPECT_EQ(backend.scans.front().start_key, expected_start.value());
  EXPECT_EQ(backend.scans.front().limit, 1U);
}

TEST(TxnContextTest, DeleteVersionAndEmptyHistoryReturnNotFound) {
  FakeTimestampOracle oracle;
  oracle.timestamp = 100;
  FakeBackend backend;
  FakeLockResolver resolver;
  backend.StoreCommitted(
      "deleted", 60, 90, MvccOperation::kDelete);
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());

  StatusOr<TxnGetResult> deleted =
      RunTask(context.Get("deleted"));
  ASSERT_TRUE(deleted.ok());
  EXPECT_FALSE(deleted.value().found);

  StatusOr<TxnGetResult> absent =
      RunTask(context.Get("absent"));
  ASSERT_TRUE(absent.ok());
  EXPECT_FALSE(absent.value().found);
}

TEST(TxnContextTest, ResolvesOnlyLocksThatCanAffectSnapshot) {
  FakeTimestampOracle oracle;
  oracle.timestamp = 100;
  FakeBackend backend;
  FakeLockResolver resolver;
  backend.StoreCommitted(
      "resolved", 50, 60, MvccOperation::kPut, "value");
  backend.StoreLock("resolved", "L_resolved", 90);

  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());
  StatusOr<TxnGetResult> resolved =
      RunTask(context.Get("resolved"));
  ASSERT_TRUE(resolved.ok());
  EXPECT_EQ(resolved.value().value, "value");
  EXPECT_EQ(resolver.call_count, 1U);
  EXPECT_EQ(resolver.user_key, "resolved");
  EXPECT_EQ(resolver.lock.start_ts, 90U);
  StatusOr<std::string> encoded_lock =
      EncodeLockValue(resolver.lock);
  ASSERT_TRUE(encoded_lock.ok());
  EXPECT_EQ(resolver.lock_value, encoded_lock.value());
  EXPECT_EQ(resolver.read_ts, 100U);

  backend.StoreLock("newer", "L_newer", 110);
  StatusOr<TxnGetResult> newer =
      RunTask(context.Get("newer"));
  ASSERT_TRUE(newer.ok());
  EXPECT_FALSE(newer.value().found);
  EXPECT_EQ(resolver.call_count, 1U);
}

TEST(TxnContextTest, PropagatesLockAndBackendFailures) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());

  backend.StoreLock("locked", "L_locked", 50);
  resolver.result = raftkv::Status::Timeout("lock wait timeout");
  StatusOr<TxnGetResult> failed =
      RunTask(context.Get("locked"));
  ASSERT_FALSE(failed.ok());
  EXPECT_EQ(failed.status().code(), raftkv::Code::kTimeout);

  backend.get_failure = raftkv::Status::NotLeader("new leader");
  StatusOr<TxnGetResult> not_leader =
      RunTask(context.Get("other"));
  ASSERT_FALSE(not_leader.ok());
  EXPECT_EQ(not_leader.status().code(), raftkv::Code::kNotLeader);

  backend.get_failure.reset();
  backend.scan_failure = raftkv::Status::IOError("scan failed");
  StatusOr<TxnGetResult> scan_failed =
      RunTask(context.Get("scan-key"));
  ASSERT_FALSE(scan_failed.ok());
  EXPECT_EQ(scan_failed.status().code(), raftkv::Code::kIOError);
}

TEST(TxnContextTest, RejectsCorruptMvccRecords) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());

  StatusOr<std::string> lock_key = EncodeLockKey("bad-lock");
  ASSERT_TRUE(lock_key.ok());
  backend.values.emplace(lock_key.value(), "broken");
  StatusOr<TxnGetResult> bad_lock =
      RunTask(context.Get("bad-lock"));
  ASSERT_FALSE(bad_lock.ok());
  EXPECT_EQ(bad_lock.status().code(), raftkv::Code::kCorruption);

  backend.StoreWriteOnly("missing-data", 40, 50);
  StatusOr<std::string> write_key =
      EncodeWriteKey("missing-data", 50);
  ASSERT_TRUE(write_key.ok());
  auto write = backend.values.find(write_key.value());
  ASSERT_NE(write, backend.values.end());
  MvccWriteRecord put_record;
  put_record.start_ts = 40;
  put_record.operation = MvccOperation::kPut;
  StatusOr<std::string> put_value =
      EncodeWriteValue(put_record);
  ASSERT_TRUE(put_value.ok());
  write->second = std::move(put_value).value();

  StatusOr<TxnGetResult> missing_data =
      RunTask(context.Get("missing-data"));
  ASSERT_FALSE(missing_data.ok());
  EXPECT_EQ(missing_data.status().code(), raftkv::Code::kCorruption);
}

TEST(TxnContextTest, ReturnsDeterministicWriteSet) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());

  ASSERT_TRUE(context.Set("b", "old").ok());
  ASSERT_TRUE(context.Set("a", "value-a").ok());
  ASSERT_TRUE(context.Set("b", "new").ok());
  ASSERT_TRUE(context.Delete("c").ok());

  const std::vector<TxnWrite> writes = context.Writes();
  ASSERT_EQ(writes.size(), 3U);
  EXPECT_EQ(writes[0].key, "a");
  EXPECT_EQ(writes[0].type, TxnWriteType::kPut);
  EXPECT_EQ(writes[0].value, "value-a");
  EXPECT_EQ(writes[1].key, "b");
  EXPECT_EQ(writes[1].value, "new");
  EXPECT_EQ(writes[2].key, "c");
  EXPECT_EQ(writes[2].type, TxnWriteType::kDelete);
  EXPECT_TRUE(writes[2].value.empty());
}

TEST(TxnContextTest, RejectsInvalidLifecycleAndArguments) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  EXPECT_THROW(TxnContext(nullptr, &backend, &resolver),
               std::invalid_argument);
  EXPECT_THROW(TxnContext(&oracle, nullptr, &resolver),
               std::invalid_argument);
  EXPECT_THROW(TxnContext(&oracle, &backend, nullptr),
               std::invalid_argument);

  TxnContext context(&oracle, &backend, &resolver);
  EXPECT_EQ(context.Set("key", "value").code(),
            raftkv::Code::kInvalidArgument);
  StatusOr<TxnGetResult> not_started =
      RunTask(context.Get("key"));
  ASSERT_FALSE(not_started.ok());
  EXPECT_EQ(not_started.status().code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(RunTask(context.Begin()).ok());
  EXPECT_EQ(context.Set("", "value").code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(context.Delete("").code(),
            raftkv::Code::kInvalidArgument);
  StatusOr<TxnGetResult> empty_key =
      RunTask(context.Get(""));
  ASSERT_FALSE(empty_key.ok());
  EXPECT_EQ(empty_key.status().code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(context.MarkCommitted().ok());
  EXPECT_EQ(context.state(), TxnState::kCommitted);
  EXPECT_EQ(context.Set("key", "value").code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(context.MarkRolledBack().code(),
            raftkv::Code::kInvalidArgument);
}

TEST(TxnContextTest, MarksRollbackAndRejectsInvalidTimestamp) {
  FakeTimestampOracle oracle;
  FakeBackend backend;
  FakeLockResolver resolver;
  TxnContext context(&oracle, &backend, &resolver);
  ASSERT_TRUE(RunTask(context.Begin()).ok());
  ASSERT_TRUE(context.MarkRolledBack().ok());
  EXPECT_EQ(context.state(), TxnState::kRolledBack);
  EXPECT_EQ(context.MarkCommitted().code(),
            raftkv::Code::kInvalidArgument);

  FakeTimestampOracle invalid_oracle;
  invalid_oracle.timestamp = 0;
  TxnContext invalid(
      &invalid_oracle, &backend, &resolver);
  const raftkv::Status status = RunTask(invalid.Begin());
  EXPECT_EQ(status.code(), raftkv::Code::kCorruption);
  EXPECT_EQ(invalid.state(), TxnState::kNotStarted);

  FakeTimestampOracle failed_oracle;
  failed_oracle.failure = raftkv::Status::Timeout("tso timeout");
  TxnContext failed(&failed_oracle, &backend, &resolver);
  const raftkv::Status failed_status = RunTask(failed.Begin());
  EXPECT_EQ(failed_status.code(), raftkv::Code::kTimeout);
  EXPECT_EQ(failed.state(), TxnState::kNotStarted);
}

}  // namespace
}  // namespace raftproxy
