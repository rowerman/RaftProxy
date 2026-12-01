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

#include "raftproxy/server/client_session.h"
#include "raftproxy/server/command_executor.h"
#include "raftproxy/txn/mvcc_codec.h"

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

RespValue Command(std::initializer_list<std::string> parts) {
  RespValue command;
  command.type = RespType::kArray;
  for (const std::string& part : parts) {
    command.elements.push_back([](const std::string& text) {
      RespValue value;
      value.type = RespType::kBulkString;
      value.text = text;
      return value;
    }(part));
  }
  return command;
}

class FakeCommandExecutor final : public CommandExecutor {
 public:
  std::size_t calls = 0;

  Task<RespValue> Execute(const RespValue&) override {
    ++calls;
    RespValue response;
    response.type = RespType::kSimpleString;
    response.text = "KV";
    co_return response;
  }
};

class QueueTimestampOracle final : public TxnTimestampOracle {
 public:
  std::vector<std::uint64_t> timestamps{100, 200, 300, 400};
  std::size_t next_index = 0;

  Task<StatusOr<std::uint64_t>> GetTimestamp() override {
    if (next_index >= timestamps.size()) {
      co_return raftkv::Status::Corruption("TSO queue exhausted");
    }
    co_return timestamps[next_index++];
  }
};

class FakeTxnBackend final : public TxnBackend,
                             public TxnCoordinatorBackend {
 public:
  std::map<std::string, std::string> values;
  std::map<std::string, std::uint64_t> regions;
  std::size_t atomic_calls = 0;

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
    MvccWriteRecord record;
    record.start_ts = start_ts;
    record.operation = operation;
    StatusOr<std::string> write_value = EncodeWriteValue(record);
    if (!write_key.ok() || !write_value.ok()) {
      throw std::runtime_error("failed to store write");
    }
    values.insert_or_assign(
        std::move(write_key).value(), std::move(write_value).value());
    if (operation == MvccOperation::kPut) {
      StatusOr<std::string> data_key =
          EncodeDataKey(user_key, start_ts);
      if (!data_key.ok()) {
        throw std::runtime_error("failed to store data");
      }
      values.insert_or_assign(
          std::move(data_key).value(), std::string(value));
    }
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
    auto iterator = values.find(std::string(key));
    if (iterator == values.end()) {
      response.status = KvResponseStatus::kNotFound;
      co_return response;
    }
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
    static_cast<void>(routing_key);
    ++atomic_calls;
    for (const KvCondition& condition : conditions) {
      auto iterator = values.find(condition.key);
      switch (condition.type) {
        case KvConditionType::kKeyNotExists:
          if (iterator != values.end()) {
            co_return raftkv::Status::InvalidArgument("key exists");
          }
          break;
        case KvConditionType::kKeyEquals:
          if (iterator == values.end() ||
              iterator->second != condition.value) {
            co_return raftkv::Status::InvalidArgument(
                "key mismatch");
          }
          break;
        case KvConditionType::kRangeEmpty: {
          iterator = values.lower_bound(condition.key);
          if (iterator != values.end() &&
              iterator->first < condition.end_key) {
            co_return raftkv::Status::InvalidArgument(
                "range not empty");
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
    co_return raftkv::Status::OK();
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

struct SessionFixture {
  FakeCommandExecutor executor;
  QueueTimestampOracle oracle;
  FakeTxnBackend backend;
  NoopLockResolver resolver;
  TxnCoordinator coordinator;
  ClientSession session;

  SessionFixture()
      : coordinator(&oracle, &backend, &resolver),
        session(&executor, &oracle, &backend, &resolver, &coordinator) {
    backend.SetRegion("a", 1);
    backend.SetRegion("b", 1);
  }
};

TEST(ClientSessionTest, DelegatesRegularCommands) {
  SessionFixture fixture;
  RespValue response = RunTask(
      fixture.session.Execute(Command({"GET", "key"})));
  EXPECT_EQ(response.type, RespType::kSimpleString);
  EXPECT_EQ(response.text, "KV");
  EXPECT_EQ(fixture.executor.calls, 1U);
  EXPECT_FALSE(fixture.session.transaction_active());
}

TEST(ClientSessionTest, QueuesAndCommitsTransaction) {
  SessionFixture fixture;
  RespValue multi =
      RunTask(fixture.session.Execute(Command({"MULTI"})));
  EXPECT_EQ(multi.text, "OK");
  EXPECT_TRUE(fixture.session.transaction_active());

  RespValue queued = RunTask(
      fixture.session.Execute(Command({"SET", "a", "value"})));
  EXPECT_EQ(queued.text, "QUEUED");
  queued = RunTask(
      fixture.session.Execute(Command({"GET", "a"})));
  EXPECT_EQ(queued.text, "QUEUED");
  EXPECT_EQ(fixture.session.queued_commands(), 2U);

  RespValue executed =
      RunTask(fixture.session.Execute(Command({"EXEC"})));
  ASSERT_EQ(executed.type, RespType::kArray);
  ASSERT_EQ(executed.elements.size(), 2U);
  EXPECT_EQ(executed.elements[0].type, RespType::kSimpleString);
  EXPECT_EQ(executed.elements[0].text, "OK");
  EXPECT_EQ(executed.elements[1].type, RespType::kBulkString);
  EXPECT_EQ(executed.elements[1].text, "value");
  EXPECT_FALSE(fixture.session.transaction_active());
  EXPECT_EQ(fixture.executor.calls, 0U);
  EXPECT_GE(fixture.backend.atomic_calls, 2U);

  StatusOr<std::string> write_key = EncodeWriteKey("a", 200);
  ASSERT_TRUE(write_key.ok());
  EXPECT_NE(fixture.backend.values.find(write_key.value()),
            fixture.backend.values.end());
}

TEST(ClientSessionTest, SupportsBeginCommitAliases) {
  SessionFixture fixture;
  RespValue response =
      RunTask(fixture.session.Execute(Command({"BEGIN"})));
  EXPECT_EQ(response.text, "OK");
  RunTask(fixture.session.Execute(Command({"SET", "a", "1"})));
  response = RunTask(fixture.session.Execute(Command({"COMMIT"})));
  ASSERT_EQ(response.type, RespType::kArray);
  EXPECT_EQ(response.elements.size(), 1U);
  EXPECT_FALSE(fixture.session.transaction_active());
}

TEST(ClientSessionTest, DiscardAndRollbackDoNotWrite) {
  SessionFixture fixture;
  RunTask(fixture.session.Execute(Command({"MULTI"})));
  RunTask(fixture.session.Execute(Command({"SET", "a", "1"})));
  RespValue response =
      RunTask(fixture.session.Execute(Command({"DISCARD"})));
  EXPECT_EQ(response.text, "OK");
  EXPECT_EQ(fixture.backend.atomic_calls, 0U);
  EXPECT_FALSE(fixture.session.transaction_active());

  RunTask(fixture.session.Execute(Command({"BEGIN"})));
  RunTask(fixture.session.Execute(Command({"SET", "b", "2"})));
  response = RunTask(fixture.session.Execute(Command({"ROLLBACK"})));
  EXPECT_EQ(response.text, "OK");
  EXPECT_EQ(fixture.backend.atomic_calls, 0U);
}

TEST(ClientSessionTest, InvalidQueuedCommandCausesExecAbort) {
  SessionFixture fixture;
  RunTask(fixture.session.Execute(Command({"MULTI"})));
  RespValue invalid = RunTask(
      fixture.session.Execute(Command({"SET", "a"})));
  EXPECT_EQ(invalid.type, RespType::kError);
  EXPECT_TRUE(fixture.session.transaction_dirty());

  RespValue aborted =
      RunTask(fixture.session.Execute(Command({"EXEC"})));
  EXPECT_EQ(aborted.type, RespType::kError);
  EXPECT_TRUE(aborted.text.starts_with("EXECABORT"));
  EXPECT_FALSE(fixture.session.transaction_active());

  RespValue restarted =
      RunTask(fixture.session.Execute(Command({"BEGIN"})));
  EXPECT_EQ(restarted.text, "OK");
  EXPECT_FALSE(fixture.session.transaction_dirty());
}

TEST(ClientSessionTest, ReadOnlyTransactionSkipsTwoPhaseCommit) {
  SessionFixture fixture;
  fixture.backend.StoreCommitted(
      "a", 50, 60, MvccOperation::kPut, "committed");
  RunTask(fixture.session.Execute(Command({"MULTI"})));
  RunTask(fixture.session.Execute(Command({"GET", "a"})));
  RespValue response =
      RunTask(fixture.session.Execute(Command({"EXEC"})));
  ASSERT_EQ(response.type, RespType::kArray);
  ASSERT_EQ(response.elements.size(), 1U);
  EXPECT_EQ(response.elements[0].text, "committed");
  EXPECT_EQ(fixture.backend.atomic_calls, 0U);
}

TEST(ClientSessionTest, KeepsTransactionStatePerSession) {
  FakeCommandExecutor executor;
  QueueTimestampOracle oracle;
  FakeTxnBackend backend;
  NoopLockResolver resolver;
  TxnCoordinator coordinator(&oracle, &backend, &resolver);
  ClientSession first(
      &executor, &oracle, &backend, &resolver, &coordinator);
  ClientSession second(
      &executor, &oracle, &backend, &resolver, &coordinator);

  RunTask(first.Execute(Command({"BEGIN"})));
  RunTask(first.Execute(Command({"SET", "a", "1"})));
  EXPECT_TRUE(first.transaction_active());
  EXPECT_FALSE(second.transaction_active());

  RespValue second_exec = RunTask(second.Execute(Command({"EXEC"})));
  EXPECT_EQ(second_exec.type, RespType::kError);
  EXPECT_EQ(first.queued_commands(), 1U);
}

TEST(ClientSessionTest, RejectsInvalidConstructionAndCommandState) {
  FakeCommandExecutor executor;
  QueueTimestampOracle oracle;
  FakeTxnBackend backend;
  NoopLockResolver resolver;
  TxnCoordinator coordinator(&oracle, &backend, &resolver);
  EXPECT_THROW(
      ClientSession(nullptr, &oracle, &backend, &resolver, &coordinator),
      std::invalid_argument);
  EXPECT_THROW(
      ClientSession(&executor, nullptr, &backend, &resolver, &coordinator),
      std::invalid_argument);
  EXPECT_THROW(
      ClientSession(&executor, &oracle, nullptr, &resolver, &coordinator),
      std::invalid_argument);
  EXPECT_THROW(
      ClientSession(&executor, &oracle, &backend, nullptr, &coordinator),
      std::invalid_argument);
  EXPECT_THROW(
      ClientSession(&executor, &oracle, &backend, &resolver, nullptr),
      std::invalid_argument);

  ClientSession session(
      &executor, &oracle, &backend, &resolver, &coordinator);
  RespValue invalid = RunTask(session.Execute(RespValue{}));
  EXPECT_EQ(invalid.type, RespType::kError);
  RespValue exec = RunTask(session.Execute(Command({"EXEC"})));
  EXPECT_EQ(exec.type, RespType::kError);
  RespValue discard =
      RunTask(session.Execute(Command({"DISCARD"})));
  EXPECT_EQ(discard.type, RespType::kError);
}

}  // namespace
}  // namespace raftproxy
