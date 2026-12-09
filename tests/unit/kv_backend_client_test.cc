#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "rpc_kv.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/coro/executor.h"
#include "raftproxy/coro/when_all.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/storage_client/kv_backend_client.h"

namespace raftproxy {
namespace {

constexpr std::size_t kConcurrentCalls = 50;

struct MockPdState {
  std::string kv_address;
  std::string next_address_after_first_request;
  uint64_t region_id = 41;
  uint64_t epoch_version = 1;
  std::size_t request_count = 0;
};

struct MockKvState {
  raftkv::EventLoop* loop = nullptr;
  raftkv::proto::StatusCode get_status =
      raftkv::proto::STATUS_CODE_OK;
  raftkv::proto::StatusCode put_status =
      raftkv::proto::STATUS_CODE_OK;
  raftkv::proto::StatusCode delete_status =
      raftkv::proto::STATUS_CODE_OK;
  raftkv::proto::StatusCode batch_status =
      raftkv::proto::STATUS_CODE_OK;
  std::string get_leader_hint;
  std::string put_leader_hint;
  std::string delete_leader_hint;
  std::string batch_leader_hint;
  std::string value = "initial";
  std::size_t get_count = 0;
  std::size_t put_count = 0;
  std::size_t delete_count = 0;
  std::size_t batch_count = 0;
  uint64_t put_client_id = 0;
  uint64_t put_sequence = 0;
  std::string put_key;
  std::string put_value;
  uint64_t delete_client_id = 0;
  uint64_t delete_sequence = 0;
  std::string delete_key;
  uint64_t batch_client_id = 0;
  uint64_t batch_sequence = 0;
  std::vector<uint64_t> batch_sequences;
  std::vector<raftkv::proto::KvWrite> batch_writes;
  std::vector<raftkv::proto::KvWriteCondition> batch_conditions;
  bool delay_first_batch = false;
  bool first_batch_pending = false;
  bool batch_overlap = false;
  bool deleted = false;
  bool update_pd_on_get = false;
  std::shared_ptr<MockPdState> pd_state;
  std::string next_pd_address;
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

KvBackendClientOptions MakeBackendOptions(
    uint32_t max_attempts = 4,
    uint32_t failure_threshold = 2,
    uint64_t open_duration_ms = 20) {
  KvBackendClientOptions options;
  options.rpc_timeout_ms = 1000;
  options.max_attempts = max_attempts;
  options.initial_backoff_ms = 1;
  options.max_backoff_ms = 4;
  options.circuit_breaker.failure_threshold = failure_threshold;
  options.circuit_breaker.open_duration_ms = open_duration_ms;
  options.circuit_breaker.half_open_max_calls = 1;
  return options;
}

raftkv::Status RegisterPdHandler(
    raftkv::RpcServer* server,
    const std::shared_ptr<MockPdState>& state) {
  return server->RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [state](const raftkv::RpcFrame&,
              raftkv::RpcReplyCallback done) {
        ++state->request_count;
        raftpd::proto::GetRegionResponse response;
        const std::string leader_address = state->kv_address;
        if (!state->next_address_after_first_request.empty()) {
          state->kv_address =
              state->next_address_after_first_request;
          state->next_address_after_first_request.clear();
        }
        auto* region = response.mutable_region();
        region->set_id(state->region_id);
        region->set_start_key("");
        region->set_end_key("z");
        region->mutable_epoch()->set_conf_ver(1);
        region->mutable_epoch()->set_version(state->epoch_version);
        response.mutable_leader()->set_id(7);
        response.mutable_leader()->set_store_id(9);
        response.mutable_leader_store()->set_id(9);
        response.mutable_leader_store()->set_address(
            leader_address);
        done(raftkv::Status::OK(), &response);
      });
}

raftkv::Status RegisterKvHandlers(
    raftkv::RpcServer* server,
    const std::shared_ptr<MockKvState>& state) {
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
        if (state->update_pd_on_get && state->pd_state != nullptr) {
          state->pd_state->kv_address = state->next_pd_address;
          state->pd_state->epoch_version += 1;
          state->update_pd_on_get = false;
        }

        raftkv::proto::KvGetResponse response;
        if (state->get_status == raftkv::proto::STATUS_CODE_OK) {
          if (state->deleted) {
            response.set_status(
                raftkv::proto::STATUS_CODE_NOT_FOUND);
          } else {
            response.set_status(
                raftkv::proto::STATUS_CODE_OK);
            response.set_value(state->value);
          }
        } else {
          response.set_status(state->get_status);
          response.set_message("mock get failure");
          response.set_leader_hint(state->get_leader_hint);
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
        state->put_client_id = request.client_id();
        state->put_sequence = request.seq_num();
        state->put_key = request.key();
        state->put_value = request.value();
        if (state->put_status == raftkv::proto::STATUS_CODE_OK) {
          state->value = request.value();
          state->deleted = false;
        }

        raftkv::proto::KvPutResponse response;
        response.set_status(state->put_status);
        if (state->put_status != raftkv::proto::STATUS_CODE_OK) {
          response.set_message("mock put failure");
          response.set_leader_hint(state->put_leader_hint);
        }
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
        state->delete_client_id = request.client_id();
        state->delete_sequence = request.seq_num();
        state->delete_key = request.key();
        if (state->delete_status == raftkv::proto::STATUS_CODE_OK) {
          state->deleted = true;
        }

        raftkv::proto::KvDeleteResponse response;
        response.set_status(state->delete_status);
        if (state->delete_status != raftkv::proto::STATUS_CODE_OK) {
          response.set_message("mock delete failure");
          response.set_leader_hint(state->delete_leader_hint);
        }
        done(raftkv::Status::OK(), &response);
      });
  if (!status.ok()) {
    return status;
  }

  return server->RegisterMethod(
      raftkv::kKvBatchWriteRpcMethod,
      [state](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvBatchWriteRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid batch write request"),
               nullptr);
          return;
        }

        ++state->batch_count;
        state->batch_overlap =
            state->batch_overlap || state->first_batch_pending;
        state->batch_client_id = request.client_id();
        state->batch_sequence = request.seq_num();
        state->batch_sequences.push_back(request.seq_num());
        state->batch_writes.assign(
            request.writes().begin(), request.writes().end());
        state->batch_conditions.assign(
            request.conditions().begin(),
            request.conditions().end());

        raftkv::proto::KvBatchWriteResponse response;
        response.set_status(state->batch_status);
        if (state->batch_status != raftkv::proto::STATUS_CODE_OK) {
          response.set_message("mock batch write failure");
          response.set_leader_hint(state->batch_leader_hint);
        }
        if (state->delay_first_batch && state->batch_count == 1) {
          state->first_batch_pending = true;
          state->loop->RunAfter(
              50,
              [state, done = std::move(done),
               response = std::move(response)]() mutable {
                state->first_batch_pending = false;
                done(raftkv::Status::OK(), &response);
              });
          return;
        }
        done(raftkv::Status::OK(), &response);
      });
}

struct SingleCallSummary {
  std::optional<StatusOr<KvResponse>> result;
  bool exception = false;
};

Task<void> RunSingleCall(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    std::string key,
    KvOperation operation,
    std::string value,
    SingleCallSummary* summary) {
  try {
    summary->result.emplace(co_await client->ExecuteOnKey(
        key, operation, value, true));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct BatchWriteSummary {
  std::optional<StatusOr<KvResponse>> result;
  bool exception = false;
};

struct ConditionalWriteSummary {
  std::optional<StatusOr<KvResponse>> result;
  bool exception = false;
};

Task<void> RunBatchWrite(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    std::vector<KvWriteEntry> writes,
    BatchWriteSummary* summary) {
  try {
    summary->result.emplace(
        co_await client->ExecuteBatchWrite(writes));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

Task<void> RunConditionalBatchWrite(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    std::string routing_key,
    std::vector<KvWriteEntry> writes,
    std::vector<KvCondition> conditions,
    ConditionalWriteSummary* summary) {
  try {
    summary->result.emplace(
        co_await client->ExecuteCheckAndBatchWrite(
            routing_key, std::move(writes),
            std::move(conditions)));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct CrudSummary {
  std::optional<StatusOr<KvResponse>> initial;
  std::optional<StatusOr<KvResponse>> put;
  std::optional<StatusOr<KvResponse>> updated;
  std::optional<StatusOr<KvResponse>> deleted;
  std::optional<StatusOr<KvResponse>> missing;
  bool exception = false;
};

Task<void> RunCrud(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    CrudSummary* summary) {
  try {
    summary->initial.emplace(
        co_await client->ExecuteOnKey("user:1", KvOperation::kGet));
    summary->put.emplace(
        co_await client->ExecuteOnKey(
            "user:1", KvOperation::kPut, "updated"));
    summary->updated.emplace(
        co_await client->ExecuteOnKey("user:1", KvOperation::kGet));
    summary->deleted.emplace(
        co_await client->ExecuteOnKey(
            "user:1", KvOperation::kDelete));
    summary->missing.emplace(
        co_await client->ExecuteOnKey("user:1", KvOperation::kGet));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct ConcurrentSummary {
  std::vector<StatusOr<KvResponse>> results;
  bool exception = false;
};

Task<void> RunConcurrentConditionalWrites(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    ConcurrentSummary* summary) {
  try {
    std::vector<Task<StatusOr<KvResponse>>> calls;
    for (std::size_t index = 0; index < 2; ++index) {
      const std::string key =
          "conditional:" + std::to_string(index);
      std::vector<KvWriteEntry> writes{
          {KvOperation::kPut, key, "value-" + std::to_string(index)}};
      std::vector<KvCondition> conditions{
          {KvConditionType::kKeyNotExists, key, {}, {}}};
      calls.push_back(client->ExecuteCheckAndBatchWrite(
          key, std::move(writes), std::move(conditions)));
    }
    summary->results = co_await WhenAll(std::move(calls));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

Task<void> RunConcurrentGets(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    ConcurrentSummary* summary) {
  try {
    std::vector<Task<StatusOr<KvResponse>>> calls;
    calls.reserve(kConcurrentCalls);
    for (std::size_t index = 0; index < kConcurrentCalls; ++index) {
      calls.push_back(client->ExecuteOnKey(
          "shared-key", KvOperation::kGet));
    }
    summary->results = co_await WhenAll(std::move(calls));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct CircuitSummary {
  std::optional<StatusOr<KvResponse>> first;
  std::optional<StatusOr<KvResponse>> fast_failure;
  std::optional<StatusOr<KvResponse>> recovered;
  bool exception = false;
};

Task<void> RunCircuitRecovery(
    raftkv::EventLoop* loop,
    KvBackendClient* client,
    const std::shared_ptr<MockKvState>& state,
    CircuitSummary* summary) {
  try {
    summary->first.emplace(
        co_await client->ExecuteOnKey("key", KvOperation::kGet));
    summary->fast_failure.emplace(
        co_await client->ExecuteOnKey("key", KvOperation::kGet));

    co_await AsyncSleep(loop, 30);
    state->get_status = raftkv::proto::STATUS_CODE_OK;
    state->value = "recovered";
    summary->recovered.emplace(
        co_await client->ExecuteOnKey("key", KvOperation::kGet));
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

TEST(KvBackendClientTest, ExecutesGetPutDeleteAndReturnsNotFound) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(&loop, "kv-backend-crud", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-crud-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  CrudSummary summary;
  bool timed_out = false;
  StartDriver(&loop, RunCrud(&loop, &client, &summary), &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.initial.has_value());
  ASSERT_TRUE(summary.put.has_value());
  ASSERT_TRUE(summary.updated.has_value());
  ASSERT_TRUE(summary.deleted.has_value());
  ASSERT_TRUE(summary.missing.has_value());
  ASSERT_TRUE(summary.initial->ok());
  ASSERT_TRUE(summary.put->ok());
  ASSERT_TRUE(summary.updated->ok());
  ASSERT_TRUE(summary.deleted->ok());
  ASSERT_TRUE(summary.missing->ok());
  EXPECT_EQ(summary.initial->value().value, "initial");
  EXPECT_EQ(summary.updated->value().value, "updated");
  EXPECT_EQ(summary.missing->value().status,
            KvResponseStatus::kNotFound);
  EXPECT_EQ(kv_state->get_count, 3U);
  EXPECT_EQ(kv_state->put_count, 1U);
  EXPECT_EQ(kv_state->delete_count, 1U);
  EXPECT_EQ(kv_state->put_key, "user:1");
  EXPECT_EQ(kv_state->put_value, "updated");

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, FollowsLeaderHintWithoutPdRefresh) {
  raftkv::EventLoop loop;
  raftkv::RpcServer old_server(&loop, "kv-backend-old", 0);
  raftkv::RpcServer new_server(&loop, "kv-backend-new", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-hint-pd", 0);
  auto old_state = std::make_shared<MockKvState>();
  auto new_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  old_state->get_status = raftkv::proto::STATUS_CODE_NOT_LEADER;
  new_state->value = "new-leader";

  ASSERT_TRUE(RegisterKvHandlers(&old_server, old_state).ok());
  ASSERT_TRUE(RegisterKvHandlers(&new_server, new_state).ok());
  ASSERT_TRUE(old_server.Start().ok());
  ASSERT_TRUE(new_server.Start().ok());
  old_state->get_leader_hint = Endpoint(new_server.Port());
  pd_state->kv_address = Endpoint(old_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  SingleCallSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunSingleCall(&loop, &client, "key", KvOperation::kGet, "",
                    &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().value, "new-leader");
  EXPECT_EQ(old_state->get_count, 1U);
  EXPECT_EQ(new_state->get_count, 1U);
  EXPECT_EQ(pd_state->request_count, 1U);

  pd_server.Stop();
  new_server.Stop();
  old_server.Stop();
}

TEST(KvBackendClientTest, RefreshesRegionWhenLeaderHintIsMissing) {
  raftkv::EventLoop loop;
  raftkv::RpcServer old_server(&loop, "kv-backend-stale", 0);
  raftkv::RpcServer new_server(&loop, "kv-backend-refreshed", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-refresh-pd", 0);
  auto old_state = std::make_shared<MockKvState>();
  auto new_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  old_state->get_status = raftkv::proto::STATUS_CODE_NOT_LEADER;
  old_state->update_pd_on_get = true;
  old_state->pd_state = pd_state;
  new_state->value = "refreshed";

  ASSERT_TRUE(RegisterKvHandlers(&old_server, old_state).ok());
  ASSERT_TRUE(RegisterKvHandlers(&new_server, new_state).ok());
  ASSERT_TRUE(old_server.Start().ok());
  ASSERT_TRUE(new_server.Start().ok());
  old_state->next_pd_address = Endpoint(new_server.Port());
  pd_state->kv_address = Endpoint(old_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  SingleCallSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunSingleCall(&loop, &client, "key", KvOperation::kGet, "",
                    &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().value, "refreshed");
  EXPECT_EQ(pd_state->request_count, 2U);
  EXPECT_EQ(old_state->get_count, 1U);
  EXPECT_EQ(new_state->get_count, 1U);

  pd_server.Stop();
  new_server.Stop();
  old_server.Stop();
}

TEST(KvBackendClientTest, RefreshesRegionAfterNetworkFailure) {
  raftkv::EventLoop loop;
  raftkv::RpcServer unavailable_server(
      &loop, "kv-backend-unavailable", 0);
  raftkv::RpcServer new_server(
      &loop, "kv-backend-after-network", 0);
  raftkv::RpcServer pd_server(
      &loop, "kv-backend-network-pd", 0);
  auto new_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  ASSERT_TRUE(unavailable_server.Start().ok());
  const uint16_t unavailable_port = unavailable_server.Port();
  ASSERT_TRUE(RegisterKvHandlers(&new_server, new_state).ok());
  ASSERT_TRUE(new_server.Start().ok());
  unavailable_server.Stop();

  new_state->value = "network-refreshed";
  pd_state->kv_address = Endpoint(unavailable_port);
  pd_state->next_address_after_first_request =
      Endpoint(new_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  SingleCallSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunSingleCall(&loop, &client, "key", KvOperation::kGet, "",
                    &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().value, "network-refreshed");
  EXPECT_EQ(new_state->get_count, 1U);
  EXPECT_EQ(pd_state->request_count, 2U);

  pd_server.Stop();
  new_server.Stop();
}

TEST(KvBackendClientTest, ReusesWriteIdentityAcrossLeaderRetry) {
  raftkv::EventLoop loop;
  raftkv::RpcServer old_server(&loop, "kv-backend-put-old", 0);
  raftkv::RpcServer new_server(&loop, "kv-backend-put-new", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-put-pd", 0);
  auto old_state = std::make_shared<MockKvState>();
  auto new_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  old_state->put_status = raftkv::proto::STATUS_CODE_NOT_LEADER;

  ASSERT_TRUE(RegisterKvHandlers(&old_server, old_state).ok());
  ASSERT_TRUE(RegisterKvHandlers(&new_server, new_state).ok());
  ASSERT_TRUE(old_server.Start().ok());
  ASSERT_TRUE(new_server.Start().ok());
  old_state->put_leader_hint = Endpoint(new_server.Port());
  pd_state->kv_address = Endpoint(old_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  SingleCallSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunSingleCall(&loop, &client, "write-key", KvOperation::kPut,
                    "write-value", &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(old_state->put_count, 1U);
  EXPECT_EQ(new_state->put_count, 1U);
  EXPECT_NE(new_state->put_client_id, 0U);
  EXPECT_NE(new_state->put_sequence, 0U);
  EXPECT_EQ(old_state->put_client_id,
            new_state->put_client_id);
  EXPECT_EQ(old_state->put_sequence,
            new_state->put_sequence);
  EXPECT_EQ(new_state->put_key, "write-key");
  EXPECT_EQ(new_state->put_value, "write-value");

  pd_server.Stop();
  new_server.Stop();
  old_server.Stop();
}

TEST(KvBackendClientTest, ExecutesBatchWriteInOneRpc) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(&loop, "kv-backend-batch", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-batch-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  std::vector<KvWriteEntry> writes;
  writes.push_back(
      KvWriteEntry{KvOperation::kPut, "L_key", "lock"});
  writes.push_back(
      KvWriteEntry{KvOperation::kPut, "D_key", "data"});
  writes.push_back(
      KvWriteEntry{KvOperation::kDelete, "old-key", ""});
  BatchWriteSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunBatchWrite(&loop, &client, std::move(writes), &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().status,
            KvResponseStatus::kOk);
  EXPECT_EQ(kv_state->put_count, 0U);
  EXPECT_EQ(kv_state->delete_count, 0U);
  ASSERT_EQ(kv_state->batch_count, 1U);
  EXPECT_NE(kv_state->batch_client_id, 0U);
  EXPECT_NE(kv_state->batch_sequence, 0U);
  ASSERT_EQ(kv_state->batch_writes.size(), 3U);
  EXPECT_EQ(kv_state->batch_writes[0].type(),
            raftkv::proto::KV_COMMAND_TYPE_PUT);
  EXPECT_EQ(kv_state->batch_writes[0].key(), "L_key");
  EXPECT_EQ(kv_state->batch_writes[0].value(), "lock");
  EXPECT_EQ(kv_state->batch_writes[1].key(), "D_key");
  EXPECT_EQ(kv_state->batch_writes[2].type(),
            raftkv::proto::KV_COMMAND_TYPE_DELETE);
  EXPECT_TRUE(kv_state->batch_writes[2].value().empty());

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, ExecutesConditionalBatchWithLogicalRoute) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(
      &loop, "kv-backend-conditional", 0);
  raftkv::RpcServer pd_server(
      &loop, "kv-backend-conditional-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  std::vector<KvWriteEntry> writes{
      {KvOperation::kPut, "zzz-physical", "value"},
  };
  KvCondition condition;
  condition.type = KvConditionType::kKeyNotExists;
  condition.key = "zzz-physical";
  std::vector<KvCondition> conditions{condition};
  ConditionalWriteSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunConditionalBatchWrite(
          &loop, &client, "route-key", std::move(writes),
          std::move(conditions), &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().status,
            KvResponseStatus::kOk);
  ASSERT_EQ(kv_state->batch_count, 1U);
  ASSERT_EQ(kv_state->batch_writes.size(), 1U);
  EXPECT_EQ(kv_state->batch_writes[0].key(), "zzz-physical");
  ASSERT_EQ(kv_state->batch_conditions.size(), 1U);
  EXPECT_EQ(
      kv_state->batch_conditions[0].type(),
      raftkv::proto::
          KV_WRITE_CONDITION_TYPE_KEY_NOT_EXISTS);
  EXPECT_EQ(
      kv_state->batch_conditions[0].key(), "zzz-physical");

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, RejectsInvalidConditionalBatchArguments) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(
      &loop, "kv-backend-condition-invalid", 0);
  raftkv::RpcServer pd_server(
      &loop, "kv-backend-condition-invalid-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();
  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  std::vector<KvWriteEntry> writes{
      {KvOperation::kPut, "key", "value"},
  };
  ConditionalWriteSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunConditionalBatchWrite(
          &loop, &client, "route-key", std::move(writes),
          {}, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  EXPECT_FALSE(summary.result->ok());
  EXPECT_EQ(summary.result->status().code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(kv_state->batch_count, 0U);
  EXPECT_EQ(pd_state->request_count, 0U);

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, ReusesBatchIdentityAcrossLeaderRetry) {
  raftkv::EventLoop loop;
  raftkv::RpcServer old_server(&loop, "kv-backend-batch-old", 0);
  raftkv::RpcServer new_server(&loop, "kv-backend-batch-new", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-batch-hint-pd", 0);
  auto old_state = std::make_shared<MockKvState>();
  auto new_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  old_state->batch_status = raftkv::proto::STATUS_CODE_NOT_LEADER;
  ASSERT_TRUE(RegisterKvHandlers(&old_server, old_state).ok());
  ASSERT_TRUE(RegisterKvHandlers(&new_server, new_state).ok());
  ASSERT_TRUE(old_server.Start().ok());
  ASSERT_TRUE(new_server.Start().ok());
  old_state->batch_leader_hint = Endpoint(new_server.Port());
  pd_state->kv_address = Endpoint(old_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  std::vector<KvWriteEntry> writes{
      {KvOperation::kPut, "L_key", "lock"},
      {KvOperation::kPut, "D_key", "data"},
  };
  BatchWriteSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunBatchWrite(&loop, &client, std::move(writes), &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_TRUE(summary.result->ok());
  EXPECT_EQ(old_state->batch_count, 1U);
  EXPECT_EQ(new_state->batch_count, 1U);
  EXPECT_EQ(old_state->batch_client_id,
            new_state->batch_client_id);
  EXPECT_EQ(old_state->batch_sequence,
            new_state->batch_sequence);
  EXPECT_EQ(pd_state->request_count, 1U);

  pd_server.Stop();
  new_server.Stop();
  old_server.Stop();
}

TEST(KvBackendClientTest, RejectsBatchWriteAcrossRegions) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(&loop, "kv-backend-batch-range", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-batch-range-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  std::vector<KvWriteEntry> writes{
      {KvOperation::kPut, "a", "one"},
      {KvOperation::kPut, "z", "two"},
  };
  BatchWriteSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunBatchWrite(&loop, &client, std::move(writes), &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  EXPECT_FALSE(summary.result->ok());
  EXPECT_EQ(summary.result->status().code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(kv_state->batch_count, 0U);
  EXPECT_EQ(pd_state->request_count, 1U);

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, OpensCircuitThenRecoversThroughHalfOpen) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(&loop, "kv-backend-circuit", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-circuit-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  kv_state->get_status = raftkv::proto::STATUS_CODE_TIMEOUT;
  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(
      &loop, &cache, MakeBackendOptions(2, 2, 20));
  CircuitSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunCircuitRecovery(&loop, &client, kv_state, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.first.has_value());
  ASSERT_TRUE(summary.fast_failure.has_value());
  ASSERT_TRUE(summary.recovered.has_value());
  EXPECT_FALSE(summary.first->ok());
  EXPECT_EQ(summary.first->status().code(),
            raftkv::Code::kTimeout);
  EXPECT_FALSE(summary.fast_failure->ok());
  EXPECT_EQ(summary.fast_failure->status().code(),
            raftkv::Code::kTimeout);
  EXPECT_TRUE(summary.recovered->ok());
  EXPECT_EQ(summary.recovered->value().value, "recovered");
  EXPECT_EQ(kv_state->get_count, 3U);

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, ReusesPoolForConcurrentCalls) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(&loop, "kv-backend-pool", 0);
  raftkv::RpcServer pd_server(&loop, "kv-backend-pool-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  kv_state->value = "pooled";
  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  ConcurrentSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunConcurrentGets(&loop, &client, &summary),
      &timed_out, 10000);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.results.size(), kConcurrentCalls);
  for (const StatusOr<KvResponse>& result : summary.results) {
    ASSERT_TRUE(result.ok());
    EXPECT_EQ(result.value().value, "pooled");
  }
  EXPECT_EQ(kv_state->get_count, kConcurrentCalls);

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, SerializesConditionalWritesBySequence) {
  raftkv::EventLoop loop;
  raftkv::RpcServer kv_server(
      &loop, "kv-backend-write-order", 0);
  raftkv::RpcServer pd_server(
      &loop, "kv-backend-write-order-pd", 0);
  auto kv_state = std::make_shared<MockKvState>();
  auto pd_state = std::make_shared<MockPdState>();

  kv_state->loop = &loop;
  kv_state->delay_first_batch = true;
  ASSERT_TRUE(RegisterKvHandlers(&kv_server, kv_state).ok());
  ASSERT_TRUE(kv_server.Start().ok());
  pd_state->kv_address = Endpoint(kv_server.Port());
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  ConcurrentSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunConcurrentConditionalWrites(&loop, &client, &summary),
      &timed_out, 10000);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_EQ(summary.results.size(), 2U);
  EXPECT_TRUE(summary.results[0].ok());
  EXPECT_TRUE(summary.results[1].ok());
  EXPECT_EQ(kv_state->batch_count, 2U);
  EXPECT_FALSE(kv_state->batch_overlap);
  ASSERT_EQ(kv_state->batch_sequences.size(), 2U);
  EXPECT_LT(kv_state->batch_sequences[0],
            kv_state->batch_sequences[1]);

  pd_server.Stop();
  kv_server.Stop();
}

TEST(KvBackendClientTest, RejectsInvalidArguments) {
  raftkv::EventLoop loop;
  raftkv::RpcServer pd_server(&loop, "kv-backend-invalid-pd", 0);
  auto pd_state = std::make_shared<MockPdState>();
  pd_state->kv_address = "127.0.0.1:1";
  ASSERT_TRUE(RegisterPdHandler(&pd_server, pd_state).ok());
  ASSERT_TRUE(pd_server.Start().ok());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(pd_server.Port())));
  RegionCache cache(&loop, &pd_client);
  EXPECT_THROW(KvBackendClient(nullptr, &cache),
               std::invalid_argument);
  EXPECT_THROW(KvBackendClient(&loop, nullptr),
               std::invalid_argument);

  KvBackendClientOptions invalid_timeout = MakeBackendOptions();
  invalid_timeout.rpc_timeout_ms = 0;
  EXPECT_THROW(KvBackendClient(&loop, &cache, invalid_timeout),
               std::invalid_argument);
  KvBackendClientOptions invalid_attempts = MakeBackendOptions();
  invalid_attempts.max_attempts = 0;
  EXPECT_THROW(KvBackendClient(&loop, &cache, invalid_attempts),
               std::invalid_argument);
  KvBackendClientOptions invalid_backoff = MakeBackendOptions();
  invalid_backoff.initial_backoff_ms = 10;
  invalid_backoff.max_backoff_ms = 5;
  EXPECT_THROW(KvBackendClient(&loop, &cache, invalid_backoff),
               std::invalid_argument);

  KvBackendClient client(&loop, &cache, MakeBackendOptions());
  Task<StatusOr<KvResponse>> empty_key =
      client.ExecuteOnKey("", KvOperation::kGet);
  empty_key.Resume();
  ASSERT_TRUE(empty_key.Done());
  StatusOr<KvResponse> empty_result = std::move(empty_key).Result();
  EXPECT_FALSE(empty_result.ok());
  EXPECT_EQ(empty_result.status().code(),
            raftkv::Code::kInvalidArgument);

  Task<StatusOr<KvResponse>> unknown_operation =
      client.ExecuteOnKey(
          "key", static_cast<KvOperation>(999));
  unknown_operation.Resume();
  ASSERT_TRUE(unknown_operation.Done());
  StatusOr<KvResponse> unknown_result =
      std::move(unknown_operation).Result();
  EXPECT_FALSE(unknown_result.ok());
  EXPECT_EQ(unknown_result.status().code(),
            raftkv::Code::kInvalidArgument);

  std::vector<KvWriteEntry> empty_batch;
  Task<StatusOr<KvResponse>> empty_batch_call =
      client.ExecuteBatchWrite(empty_batch);
  empty_batch_call.Resume();
  ASSERT_TRUE(empty_batch_call.Done());
  StatusOr<KvResponse> empty_batch_result =
      std::move(empty_batch_call).Result();
  EXPECT_FALSE(empty_batch_result.ok());
  EXPECT_EQ(empty_batch_result.status().code(),
            raftkv::Code::kInvalidArgument);

  std::vector<KvWriteEntry> duplicate_batch{
      {KvOperation::kPut, "same-key", "one"},
      {KvOperation::kDelete, "same-key", ""},
  };
  Task<StatusOr<KvResponse>> duplicate_call =
      client.ExecuteBatchWrite(duplicate_batch);
  duplicate_call.Resume();
  ASSERT_TRUE(duplicate_call.Done());
  StatusOr<KvResponse> duplicate_result =
      std::move(duplicate_call).Result();
  EXPECT_FALSE(duplicate_result.ok());
  EXPECT_EQ(duplicate_result.status().code(),
            raftkv::Code::kInvalidArgument);

  std::vector<KvWriteEntry> read_in_batch{
      {KvOperation::kGet, "key", ""},
  };
  Task<StatusOr<KvResponse>> read_batch_call =
      client.ExecuteBatchWrite(read_in_batch);
  read_batch_call.Resume();
  ASSERT_TRUE(read_batch_call.Done());
  StatusOr<KvResponse> read_batch_result =
      std::move(read_batch_call).Result();
  EXPECT_FALSE(read_batch_result.ok());
  EXPECT_EQ(read_batch_result.status().code(),
            raftkv::Code::kInvalidArgument);

  EXPECT_EQ(pd_state->request_count, 0U);

  pd_server.Stop();
}

}  // namespace
}  // namespace raftproxy
