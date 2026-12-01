#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "rpc_kv.pb.h"
#include "raftkv/net/buffer.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/protocol/resp_value.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/server/command_dispatcher.h"
#include "raftproxy/storage_client/kv_backend_client.h"

namespace raftproxy {
namespace {

struct MockRoute {
  std::string start_key;
  std::string end_key;
  std::string address;
  uint64_t region_id = 0;
  uint64_t store_id = 0;
};

struct MockStoreState {
  std::map<std::string, std::string> values;
  std::size_t get_count = 0;
  std::size_t put_count = 0;
  std::size_t delete_count = 0;
  raftkv::proto::StatusCode forced_get_status =
      raftkv::proto::STATUS_CODE_OK;
  std::string forced_get_message;
};

std::string Endpoint(uint16_t port) {
  return "127.0.0.1:" + std::to_string(port);
}

PdClientOptions MakePdOptions(std::string endpoint) {
  PdClientOptions options;
  options.endpoint = std::move(endpoint);
  options.rpc_timeout_ms = 1000;
  options.retry_interval_ms = 2;
  options.max_attempts = 100;
  options.max_redirects = 2;
  return options;
}

KvBackendClientOptions MakeBackendOptions() {
  KvBackendClientOptions options;
  options.rpc_timeout_ms = 1000;
  options.max_attempts = 3;
  options.initial_backoff_ms = 1;
  options.max_backoff_ms = 4;
  options.circuit_breaker.failure_threshold = 2;
  options.circuit_breaker.open_duration_ms = 20;
  return options;
}

raftkv::Status RegisterStoreHandlers(
    raftkv::RpcServer* server,
    const std::shared_ptr<MockStoreState>& state) {
  raftkv::Status status = server->RegisterMethod(
      raftkv::kKvGetRpcMethod,
      [state](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvGetRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid get request"),
               nullptr);
          return;
        }

        ++state->get_count;
        raftkv::proto::KvGetResponse response;
        if (state->forced_get_status !=
            raftkv::proto::STATUS_CODE_OK) {
          response.set_status(state->forced_get_status);
          response.set_message(state->forced_get_message);
        } else {
          const auto iterator = state->values.find(request.key());
          if (iterator == state->values.end()) {
            response.set_status(
                raftkv::proto::STATUS_CODE_NOT_FOUND);
          } else {
            response.set_status(
                raftkv::proto::STATUS_CODE_OK);
            response.set_value(iterator->second);
          }
        }
        done(raftkv::Status::OK(), &response);
      });
  if (!status.ok()) {
    return status;
  }

  status = server->RegisterMethod(
      raftkv::kKvPutRpcMethod,
      [state](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvPutRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid put request"),
               nullptr);
          return;
        }

        ++state->put_count;
        state->values[request.key()] = request.value();
        raftkv::proto::KvPutResponse response;
        response.set_status(raftkv::proto::STATUS_CODE_OK);
        done(raftkv::Status::OK(), &response);
      });
  if (!status.ok()) {
    return status;
  }

  status = server->RegisterMethod(
      raftkv::kKvDeleteRpcMethod,
      [state](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvDeleteRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid delete request"),
               nullptr);
          return;
        }

        ++state->delete_count;
        state->values.erase(request.key());
        raftkv::proto::KvDeleteResponse response;
        response.set_status(raftkv::proto::STATUS_CODE_OK);
        done(raftkv::Status::OK(), &response);
      });
  if (!status.ok()) {
    return status;
  }

  return server->RegisterMethod(
      raftkv::kKvScanRpcMethod,
      [state](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvScanRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid scan request"),
               nullptr);
          return;
        }

        raftkv::proto::KvScanResponse response;
        response.set_status(raftkv::proto::STATUS_CODE_OK);
        auto iterator = state->values.lower_bound(request.start_key());
        std::size_t added = 0;
        while (iterator != state->values.end()) {
          if (!request.end_key().empty() &&
              iterator->first >= request.end_key()) {
            break;
          }
          if (added == request.limit()) {
            response.set_has_more(true);
            break;
          }
          raftkv::proto::KvEntry* entry = response.add_entries();
          entry->set_key(iterator->first);
          entry->set_value(iterator->second);
          ++added;
          ++iterator;
        }
        done(raftkv::Status::OK(), &response);
      });
}

raftkv::Status RegisterPdHandler(
    raftkv::RpcServer* server,
    const std::shared_ptr<std::vector<MockRoute>>& routes) {
  return server->RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [routes](const raftkv::RpcFrame& frame,
               raftkv::RpcReplyCallback done) {
        raftpd::proto::GetRegionRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid region request"),
               nullptr);
          return;
        }

        const std::string& key = request.key();
        for (const MockRoute& route : *routes) {
          const bool in_range =
              route.start_key <= key &&
              (route.end_key.empty() || key < route.end_key);
          if (!in_range) {
            continue;
          }

          raftpd::proto::GetRegionResponse response;
          auto* region = response.mutable_region();
          region->set_id(route.region_id);
          region->set_start_key(route.start_key);
          region->set_end_key(route.end_key);
          region->mutable_epoch()->set_conf_ver(1);
          region->mutable_epoch()->set_version(1);
          response.mutable_leader()->set_id(7);
          response.mutable_leader()->set_store_id(route.store_id);
          response.mutable_leader_store()->set_id(route.store_id);
          response.mutable_leader_store()->set_address(route.address);
          done(raftkv::Status::OK(), &response);
          return;
        }

        raftpd::proto::GetRegionResponse response;
        response.set_error("NotFound: no matching region");
        done(raftkv::Status::OK(), &response);
      });
}

class ThreeShardCluster {
 public:
  explicit ThreeShardCluster(raftkv::EventLoop* loop)
      : shard0_server_(loop, "dispatcher-shard-0", 0),
        shard1_server_(loop, "dispatcher-shard-1", 0),
        shard2_server_(loop, "dispatcher-shard-2", 0),
        pd_server_(loop, "dispatcher-pd", 0),
        shard0_(std::make_shared<MockStoreState>()),
        shard1_(std::make_shared<MockStoreState>()),
        shard2_(std::make_shared<MockStoreState>()),
        routes_(std::make_shared<std::vector<MockRoute>>()) {}

  ~ThreeShardCluster() {
    pd_server_.Stop();
    shard2_server_.Stop();
    shard1_server_.Stop();
    shard0_server_.Stop();
  }

  bool Start() {
    if (!RegisterStoreHandlers(&shard0_server_, shard0_).ok() ||
        !RegisterStoreHandlers(&shard1_server_, shard1_).ok() ||
        !RegisterStoreHandlers(&shard2_server_, shard2_).ok() ||
        !RegisterPdHandler(&pd_server_, routes_).ok()) {
      return false;
    }
    if (!shard0_server_.Start().ok() ||
        !shard1_server_.Start().ok() ||
        !shard2_server_.Start().ok() ||
        !pd_server_.Start().ok()) {
      return false;
    }

    routes_->push_back(MockRoute{
        "", "m", Endpoint(shard0_server_.Port()), 41, 9});
    routes_->push_back(MockRoute{
        "m", "t", Endpoint(shard1_server_.Port()), 42, 10});
    routes_->push_back(MockRoute{
        "t", "", Endpoint(shard2_server_.Port()), 43, 11});
    return true;
  }

  uint16_t pd_port() const { return pd_server_.Port(); }
  const std::shared_ptr<MockStoreState>& shard0() const {
    return shard0_;
  }
  const std::shared_ptr<MockStoreState>& shard1() const {
    return shard1_;
  }
  const std::shared_ptr<MockStoreState>& shard2() const {
    return shard2_;
  }

 private:
  raftkv::RpcServer shard0_server_;
  raftkv::RpcServer shard1_server_;
  raftkv::RpcServer shard2_server_;
  raftkv::RpcServer pd_server_;
  std::shared_ptr<MockStoreState> shard0_;
  std::shared_ptr<MockStoreState> shard1_;
  std::shared_ptr<MockStoreState> shard2_;
  std::shared_ptr<std::vector<MockRoute>> routes_;
};

RespValue StringValue(std::string text) {
  RespValue value;
  value.type = RespType::kBulkString;
  value.text = std::move(text);
  return value;
}

RespValue Command(std::vector<std::string> arguments) {
  RespValue command;
  command.type = RespType::kArray;
  for (std::string& argument : arguments) {
    command.elements.push_back(StringValue(std::move(argument)));
  }
  return command;
}

std::string EncodeToString(const RespValue& value) {
  raftkv::Buffer output;
  Encode(value, &output);
  return output.RetrieveAllAsString();
}

struct CommandBatchSummary {
  std::vector<std::string> responses;
  bool exception = false;
};

Task<void> RunCommands(
    raftkv::EventLoop* loop,
    CommandDispatcher* dispatcher,
    std::vector<RespValue> commands,
    CommandBatchSummary* summary) {
  try {
    summary->responses.reserve(commands.size());
    for (const RespValue& command : commands) {
      summary->responses.push_back(
          EncodeToString(co_await dispatcher->Execute(command)));
    }
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

void StartDriver(raftkv::EventLoop* loop,
                 Task<void> driver,
                 bool* timed_out,
                 uint64_t timeout_ms = 5000) {
  loop->QueueInLoop([&driver] { driver.Resume(); });
  loop->RunAfter(timeout_ms, [loop, timed_out] {
    *timed_out = true;
    loop->Quit();
  });
  loop->Loop();
}

TEST(CommandDispatcherTest, RoutesSetGetAcrossThreeShards) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  std::vector<RespValue> commands;
  commands.push_back(Command({"SET", "alpha", "v0"}));
  commands.push_back(Command({"GET", "alpha"}));
  commands.push_back(Command({"SET", "middle", "v1"}));
  commands.push_back(Command({"GET", "middle"}));
  commands.push_back(Command({"SET", "zulu", "v2"}));
  commands.push_back(Command({"GET", "zulu"}));

  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 6U);
  EXPECT_EQ(summary.responses[0], "+OK\r\n");
  EXPECT_EQ(summary.responses[1], "$2\r\nv0\r\n");
  EXPECT_EQ(summary.responses[2], "+OK\r\n");
  EXPECT_EQ(summary.responses[3], "$2\r\nv1\r\n");
  EXPECT_EQ(summary.responses[4], "+OK\r\n");
  EXPECT_EQ(summary.responses[5], "$2\r\nv2\r\n");
  EXPECT_EQ(cluster.shard0()->values.at("alpha"), "v0");
  EXPECT_EQ(cluster.shard1()->values.at("middle"), "v1");
  EXPECT_EQ(cluster.shard2()->values.at("zulu"), "v2");
  EXPECT_EQ(cluster.shard0()->put_count, 1U);
  EXPECT_EQ(cluster.shard1()->put_count, 1U);
  EXPECT_EQ(cluster.shard2()->put_count, 1U);
}

TEST(CommandDispatcherTest, DeletesKeyAndReturnsNullAfterRemoval) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  std::vector<RespValue> commands;
  commands.push_back(Command({"SET", "alpha", "value"}));
  commands.push_back(Command({"DEL", "alpha"}));
  commands.push_back(Command({"GET", "alpha"}));
  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 3U);
  EXPECT_EQ(summary.responses[0], "+OK\r\n");
  EXPECT_EQ(summary.responses[1], ":1\r\n");
  EXPECT_EQ(summary.responses[2], "$-1\r\n");
  EXPECT_EQ(cluster.shard0()->delete_count, 1U);
  EXPECT_TRUE(cluster.shard0()->values.empty());
}

TEST(CommandDispatcherTest, AcceptsLowercaseAndBinarySafeValue) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  const std::string binary_value("a\0b\r\n", 5);
  std::vector<RespValue> commands;
  commands.push_back(Command({"set", "alpha", binary_value}));
  commands.push_back(Command({"get", "alpha"}));
  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 2U);
  EXPECT_EQ(summary.responses[0], "+OK\r\n");
  EXPECT_EQ(summary.responses[1], EncodeToString(StringValue(binary_value)));
  EXPECT_EQ(cluster.shard0()->values.at("alpha"), binary_value);
}

TEST(CommandDispatcherTest, ReturnsProtocolArityAndUnknownErrors) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  RespValue not_array;
  not_array.type = RespType::kInteger;
  not_array.integer = 1;

  RespValue empty_array;
  empty_array.type = RespType::kArray;

  RespValue null_argument = Command({"GET", "placeholder"});
  null_argument.elements[1] = RespValue{};

  std::vector<RespValue> commands;
  commands.push_back(Command({"FOO", "alpha"}));
  commands.push_back(Command({"GET"}));
  commands.push_back(Command({"SET", "alpha"}));
  commands.push_back(Command({"DEL", "alpha", "extra"}));
  commands.push_back(std::move(not_array));
  commands.push_back(std::move(empty_array));
  commands.push_back(std::move(null_argument));

  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 7U);
  EXPECT_EQ(summary.responses[0],
            "-ERR unknown command 'FOO'\r\n");
  EXPECT_EQ(summary.responses[1],
            "-ERR wrong number of arguments for 'GET' command\r\n");
  EXPECT_EQ(summary.responses[2],
            "-ERR wrong number of arguments for 'SET' command\r\n");
  EXPECT_EQ(summary.responses[3],
            "-ERR wrong number of arguments for 'DEL' command\r\n");
  EXPECT_EQ(summary.responses[4],
            "-ERR Protocol error: expected a non-empty command array\r\n");
  EXPECT_EQ(summary.responses[5],
            "-ERR Protocol error: expected a non-empty command array\r\n");
  EXPECT_EQ(summary.responses[6],
            "-ERR Protocol error: command arguments must be strings\r\n");
  EXPECT_EQ(cluster.shard0()->get_count, 0U);
  EXPECT_EQ(cluster.shard0()->put_count, 0U);
  EXPECT_EQ(cluster.shard0()->delete_count, 0U);
}

TEST(CommandDispatcherTest, ConvertsBackendErrorToSingleLineRespError) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());
  cluster.shard0()->forced_get_status =
      raftkv::proto::STATUS_CODE_INTERNAL;
  cluster.shard0()->forced_get_message = "backend\r\nfailure";

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  std::vector<RespValue> commands;
  commands.push_back(Command({"GET", "alpha"}));
  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 1U);
  EXPECT_EQ(summary.responses[0], "-ERR backend  failure\r\n");
}

TEST(CommandDispatcherTest, DispatchesMGetMSetAndScan) {
  raftkv::EventLoop loop;
  ThreeShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  CommandDispatcher dispatcher(&backend);

  std::vector<RespValue> commands;
  commands.push_back(Command(
      {"MSET", "alpha", "v0", "middle", "v1", "zulu", "v2"}));
  commands.push_back(Command(
      {"MGET", "alpha", "missing", "middle", "zulu"}));
  commands.push_back(Command({"SCAN", "", "", "2"}));
  CommandBatchSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunCommands(&loop, &dispatcher, std::move(commands),
                         &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.responses.size(), 3U);
  EXPECT_EQ(summary.responses[0], "+OK\r\n");
  EXPECT_EQ(
      summary.responses[1],
      "*4\r\n"
      "$2\r\nv0\r\n"
      "$-1\r\n"
      "$2\r\nv1\r\n"
      "$2\r\nv2\r\n");
  EXPECT_EQ(
      summary.responses[2],
      "*2\r\n"
      "$5\r\nalpha\r\n"
      "$6\r\nmiddle\r\n");
}

TEST(CommandDispatcherTest, RejectsNullBackend) {
  EXPECT_THROW(CommandDispatcher(nullptr), std::invalid_argument);
}

}  // namespace
}  // namespace raftproxy
