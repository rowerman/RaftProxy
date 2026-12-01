#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "pd.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/route/pd_client.h"

namespace raftproxy {
namespace {

std::string Endpoint(uint16_t port) {
  return "127.0.0.1:" + std::to_string(port);
}

PdClientOptions MakeOptions(std::string endpoint) {
  PdClientOptions options;
  options.endpoint = std::move(endpoint);
  options.rpc_timeout_ms = 2000;
  options.retry_interval_ms = 5;
  options.max_attempts = 400;
  options.max_redirects = 2;
  return options;
}

struct SwitchOutcome {
  std::optional<StatusOr<RegionRoute>> region;
  std::optional<StatusOr<uint64_t>> timestamp;
  bool exception = false;
};

struct SequentialRegionOutcome {
  std::optional<StatusOr<RegionRoute>> first;
  std::optional<StatusOr<RegionRoute>> second;
  bool exception = false;
};

struct RepeatedRegionOutcome {
  std::size_t completed = 0;
  bool correct = true;
  bool exception = false;
};

Task<void> RunRegionCall(
    raftkv::EventLoop* loop,
    PdClient* client,
    std::optional<StatusOr<RegionRoute>>* result,
    bool* completed) {
  result->emplace(co_await client->GetRegionByKey("key"));
  *completed = true;
  loop->Quit();
}

Task<void> RunSequentialRegionCalls(
    raftkv::EventLoop* loop,
    PdClient* client,
    SequentialRegionOutcome* outcome) {
  try {
    outcome->first.emplace(
        co_await client->GetRegionByKey("key-a"));
    outcome->second.emplace(
        co_await client->GetRegionByKey("key-b"));
  } catch (...) {
    outcome->exception = true;
  }
  loop->Quit();
}

Task<void> RunRepeatedRegionCalls(
    raftkv::EventLoop* loop,
    PdClient* client,
    std::size_t count,
    RepeatedRegionOutcome* outcome) {
  try {
    for (std::size_t index = 0; index < count; ++index) {
      StatusOr<RegionRoute> result = co_await client->GetRegionByKey(
          "key-" + std::to_string(index));
      if (!result.ok() || result.value().region_id != 61 ||
          result.value().leader_store_id != 11 ||
          result.value().leader_address != "127.0.0.1:9003") {
        outcome->correct = false;
        break;
      }
      ++outcome->completed;
    }
  } catch (...) {
    outcome->exception = true;
  }
  loop->Quit();
}

Task<void> RunSwitchCalls(
    raftkv::EventLoop* loop,
    PdClient* pd_client,
    TsoClient* tso_client,
    SwitchOutcome* outcome) {
  try {
    outcome->region.emplace(
        co_await pd_client->GetRegionByKey("user:42"));
    outcome->timestamp.emplace(
        co_await tso_client->GetTimestamp());
  } catch (...) {
    outcome->exception = true;
  }
  loop->Quit();
}

TEST(PdClientTest, FollowsLeaderHintForRegionAndTso) {
  raftkv::EventLoop loop;
  raftkv::RpcServer follower(
      &loop, "pd-follower", 0);
  raftkv::RpcServer leader(
      &loop, "pd-leader", 0);

  auto leader_region_response =
      std::make_shared<raftpd::proto::GetRegionResponse>();
  raftpd::proto::Region* region =
      leader_region_response->mutable_region();
  region->set_id(41);
  region->set_start_key("a");
  region->set_end_key("z");
  region->mutable_epoch()->set_conf_ver(3);
  region->mutable_epoch()->set_version(4);
  raftpd::proto::Peer* peer = region->add_peers();
  peer->set_id(7);
  peer->set_store_id(9);
  peer->set_role(raftpd::proto::PEER_ROLE_VOTER);
  *leader_region_response->mutable_leader() = *peer;
  leader_region_response->mutable_leader_store()->set_id(9);
  leader_region_response->mutable_leader_store()->set_address(
      "127.0.0.1:9001");

  auto leader_tso_response =
      std::make_shared<raftpd::proto::TsoResponse>();
  leader_tso_response->set_physical_ms(123);
  leader_tso_response->set_logical(7);
  leader_tso_response->set_count(1);

  ASSERT_TRUE(leader.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [leader_region_response](const raftkv::RpcFrame&,
                               raftkv::RpcReplyCallback done) {
        done(raftkv::Status::OK(), leader_region_response.get());
      }).ok());
  ASSERT_TRUE(leader.RegisterMethod(
      raftpd::kPdGetTsoRpcMethod,
      [leader_tso_response](const raftkv::RpcFrame&,
                            raftkv::RpcReplyCallback done) {
        done(raftkv::Status::OK(), leader_tso_response.get());
      }).ok());
  ASSERT_TRUE(leader.Start().ok());
  const std::string leader_endpoint = Endpoint(leader.Port());

  ASSERT_TRUE(follower.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [leader_endpoint](const raftkv::RpcFrame&,
                        raftkv::RpcReplyCallback done) {
        raftpd::proto::GetRegionResponse response;
        response.set_error("NotLeader: follower");
        response.set_leader_hint(leader_endpoint);
        done(raftkv::Status::OK(), &response);
      }).ok());
  ASSERT_TRUE(follower.RegisterMethod(
      raftpd::kPdGetTsoRpcMethod,
      [leader_endpoint](const raftkv::RpcFrame&,
                        raftkv::RpcReplyCallback done) {
        raftpd::proto::TsoResponse response;
        response.set_error("NotLeader: follower");
        response.set_leader_hint(leader_endpoint);
        done(raftkv::Status::OK(), &response);
      }).ok());
  ASSERT_TRUE(follower.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(follower.Port())));
  TsoClient tso_client(
      &loop, MakeOptions(Endpoint(follower.Port())));
  SwitchOutcome outcome;
  Task<void> driver = RunSwitchCalls(
      &loop, &pd_client, &tso_client, &outcome);
  bool timed_out = false;
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(5000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(outcome.exception);
  ASSERT_TRUE(outcome.region.has_value());
  ASSERT_TRUE(outcome.timestamp.has_value());
  ASSERT_TRUE(outcome.region->ok());
  ASSERT_TRUE(outcome.timestamp->ok());

  const RegionRoute& route = outcome.region->value();
  EXPECT_EQ(route.region_id, 41U);
  EXPECT_EQ(route.start_key, "a");
  EXPECT_EQ(route.end_key, "z");
  EXPECT_EQ(route.epoch_conf_ver, 3U);
  EXPECT_EQ(route.epoch_version, 4U);
  EXPECT_EQ(route.leader_peer_id, 7U);
  EXPECT_EQ(route.leader_store_id, 9U);
  EXPECT_EQ(route.leader_address, "127.0.0.1:9001");
  EXPECT_EQ(outcome.timestamp->value(), (123U << 18U) | 7U);

  follower.Stop();
  leader.Stop();
}

TEST(PdClientTest, ReturnsNotLeaderWithoutHint) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "pd-no-hint", 0);
  ASSERT_TRUE(server.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [](const raftkv::RpcFrame&, raftkv::RpcReplyCallback done) {
        raftpd::proto::GetRegionResponse response;
        response.set_error("NotLeader: no leader hint");
        done(raftkv::Status::OK(), &response);
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient client(&loop, MakeOptions(Endpoint(server.Port())));
  std::optional<StatusOr<RegionRoute>> result;
  bool completed = false;
  Task<void> driver =
      RunRegionCall(&loop, &client, &result, &completed);
  bool timed_out = false;

  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  EXPECT_FALSE(timed_out);
  EXPECT_TRUE(completed);
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result->ok());
  EXPECT_EQ(result->status().code(), raftkv::Code::kNotLeader);

  server.Stop();
}

TEST(PdClientTest, HandlesConsecutiveSuccessfulRegionCalls) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "pd-sequential", 0);
  auto response =
      std::make_shared<raftpd::proto::GetRegionResponse>();
  raftpd::proto::Region* region = response->mutable_region();
  region->set_id(51);
  region->set_start_key("");
  region->set_end_key("z");
  region->mutable_epoch()->set_conf_ver(1);
  region->mutable_epoch()->set_version(2);
  response->mutable_leader()->set_id(8);
  response->mutable_leader()->set_store_id(10);
  response->mutable_leader_store()->set_id(10);
  response->mutable_leader_store()->set_address("127.0.0.1:9002");
  ASSERT_TRUE(server.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [response](const raftkv::RpcFrame&,
                 raftkv::RpcReplyCallback done) {
        done(raftkv::Status::OK(), response.get());
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient client(&loop, MakeOptions(Endpoint(server.Port())));
  SequentialRegionOutcome outcome;
  bool timed_out = false;
  Task<void> driver =
      RunSequentialRegionCalls(&loop, &client, &outcome);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(outcome.exception);
  ASSERT_TRUE(outcome.first.has_value());
  ASSERT_TRUE(outcome.second.has_value());
  ASSERT_TRUE(outcome.first->ok());
  ASSERT_TRUE(outcome.second->ok());
  EXPECT_EQ(outcome.first->value().region_id, 51U);
  EXPECT_EQ(outcome.second->value().region_id, 51U);

  server.Stop();
}

TEST(PdClientTest, HandlesRepeatedSuccessfulRegionCalls) {
  constexpr std::size_t kCallCount = 1000;
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "pd-repeated", 0);
  auto response =
      std::make_shared<raftpd::proto::GetRegionResponse>();
  raftpd::proto::Region* region = response->mutable_region();
  region->set_id(61);
  region->set_start_key("");
  region->set_end_key("z");
  region->mutable_epoch()->set_conf_ver(1);
  region->mutable_epoch()->set_version(2);
  response->mutable_leader()->set_id(9);
  response->mutable_leader()->set_store_id(11);
  response->mutable_leader_store()->set_id(11);
  response->mutable_leader_store()->set_address("127.0.0.1:9003");
  std::size_t request_count = 0;
  ASSERT_TRUE(server.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [response, &request_count](const raftkv::RpcFrame&,
                                 raftkv::RpcReplyCallback done) {
        ++request_count;
        done(raftkv::Status::OK(), response.get());
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient client(&loop, MakeOptions(Endpoint(server.Port())));
  RepeatedRegionOutcome outcome;
  bool timed_out = false;
  Task<void> driver =
      RunRepeatedRegionCalls(&loop, &client, kCallCount, &outcome);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(10000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(outcome.exception);
  EXPECT_TRUE(outcome.correct);
  EXPECT_EQ(outcome.completed, kCallCount);
  EXPECT_EQ(request_count, kCallCount);

  server.Stop();
}

TEST(PdClientTest, RejectsIncompleteRegionAndTsoResponses) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "pd-invalid-response", 0);
  ASSERT_TRUE(server.RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [](const raftkv::RpcFrame&, raftkv::RpcReplyCallback done) {
        raftpd::proto::GetRegionResponse response;
        done(raftkv::Status::OK(), &response);
      }).ok());
  ASSERT_TRUE(server.RegisterMethod(
      raftpd::kPdGetTsoRpcMethod,
      [](const raftkv::RpcFrame&, raftkv::RpcReplyCallback done) {
        raftpd::proto::TsoResponse response;
        response.set_count(2);
        response.set_physical_ms(1);
        done(raftkv::Status::OK(), &response);
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  TsoClient tso_client(
      &loop, MakeOptions(Endpoint(server.Port())));
  SwitchOutcome outcome;
  Task<void> driver = RunSwitchCalls(
      &loop, &pd_client, &tso_client, &outcome);
  bool timed_out = false;
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(outcome.exception);
  ASSERT_TRUE(outcome.region.has_value());
  ASSERT_TRUE(outcome.timestamp.has_value());
  EXPECT_FALSE(outcome.region->ok());
  EXPECT_EQ(outcome.region->status().code(),
            raftkv::Code::kCorruption);
  EXPECT_FALSE(outcome.timestamp->ok());
  EXPECT_EQ(outcome.timestamp->status().code(),
            raftkv::Code::kCorruption);

  server.Stop();
}

TEST(PdClientTest, RejectsInvalidOptions) {
  raftkv::EventLoop loop;
  PdClientOptions options;
  options.endpoint = "missing-port-separator";
  EXPECT_THROW(PdClient(&loop, options), std::invalid_argument);

  options.endpoint = "127.0.0.1:1";
  options.rpc_timeout_ms = 0;
  EXPECT_THROW(PdClient(&loop, options), std::invalid_argument);
  EXPECT_THROW(TsoClient(&loop, options), std::invalid_argument);
}

}  // namespace
}  // namespace raftproxy
