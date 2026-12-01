#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "rpc_kv.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/server/scatter_gather.h"
#include "raftproxy/storage_client/kv_backend_client.h"

namespace raftproxy {
namespace {

constexpr std::size_t kShardCount = 5;
constexpr std::size_t kKeysPerShard = 20;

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
  std::size_t scan_count = 0;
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
        const auto iterator = state->values.find(request.key());
        if (iterator == state->values.end()) {
          response.set_status(
              raftkv::proto::STATUS_CODE_NOT_FOUND);
        } else {
          response.set_status(raftkv::proto::STATUS_CODE_OK);
          response.set_value(iterator->second);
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

        ++state->scan_count;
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

        for (const MockRoute& route : *routes) {
          const std::string& key = request.key();
          if (route.start_key <= key &&
              (route.end_key.empty() || key < route.end_key)) {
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
            response.mutable_leader_store()->set_address(
                route.address);
            done(raftkv::Status::OK(), &response);
            return;
          }
        }

        raftpd::proto::GetRegionResponse response;
        response.set_error("NotFound: no matching region");
        done(raftkv::Status::OK(), &response);
      });
}

class FiveShardCluster {
 public:
  explicit FiveShardCluster(raftkv::EventLoop* loop)
      : pd_server_(loop, "scatter-gather-pd", 0),
        routes_(std::make_shared<std::vector<MockRoute>>()) {
    for (std::size_t index = 0; index < kShardCount; ++index) {
      servers_.push_back(std::make_unique<raftkv::RpcServer>(
          loop, "scatter-gather-shard-" + std::to_string(index), 0));
      states_.push_back(std::make_shared<MockStoreState>());
    }
  }

  ~FiveShardCluster() {
    pd_server_.Stop();
    for (auto& server : servers_) {
      server->Stop();
    }
  }

  bool Start() {
    for (std::size_t index = 0; index < kShardCount; ++index) {
      if (!RegisterStoreHandlers(
              servers_[index].get(), states_[index]).ok()) {
        return false;
      }
    }
    if (!RegisterPdHandler(&pd_server_, routes_).ok() ||
        !pd_server_.Start().ok()) {
      return false;
    }
    for (auto& server : servers_) {
      if (!server->Start().ok()) {
        return false;
      }
    }

    const std::vector<std::string> starts = {"", "g", "m", "s", "w"};
    const std::vector<std::string> ends = {"g", "m", "s", "w", ""};
    for (std::size_t index = 0; index < kShardCount; ++index) {
      routes_->push_back(MockRoute{
          starts[index], ends[index],
          Endpoint(servers_[index]->Port()),
          41 + index, 9 + index});
    }
    return true;
  }

  uint16_t pd_port() const { return pd_server_.Port(); }
  const std::shared_ptr<MockStoreState>& state(
      std::size_t index) const {
    return states_[index];
  }

 private:
  std::vector<std::unique_ptr<raftkv::RpcServer>> servers_;
  raftkv::RpcServer pd_server_;
  std::vector<std::shared_ptr<MockStoreState>> states_;
  std::shared_ptr<std::vector<MockRoute>> routes_;
};

std::string Key(const std::string& prefix, std::size_t index) {
  std::string suffix = std::to_string(index);
  if (suffix.size() < 3) {
    suffix.insert(0, 3 - suffix.size(), '0');
  }
  return prefix + suffix;
}

std::vector<std::string> AllKeys() {
  const std::vector<std::string> prefixes = {"a", "g", "m", "s", "w"};
  std::vector<std::string> keys;
  keys.reserve(kShardCount * kKeysPerShard);
  for (const std::string& prefix : prefixes) {
    for (std::size_t index = 0; index < kKeysPerShard; ++index) {
      keys.push_back(Key(prefix, index));
    }
  }
  return keys;
}

std::string ValueFor(const std::string& key) {
  return "value:" + key;
}

void PopulateCluster(FiveShardCluster* cluster) {
  const std::vector<std::string> prefixes = {"a", "g", "m", "s", "w"};
  for (std::size_t shard = 0; shard < kShardCount; ++shard) {
    for (std::size_t index = 0; index < kKeysPerShard; ++index) {
      const std::string key = Key(prefixes[shard], index);
      cluster->state(shard)->values[key] = ValueFor(key);
    }
  }
}

std::vector<std::string_view> Views(
    const std::vector<std::string>& values) {
  std::vector<std::string_view> result;
  result.reserve(values.size());
  for (const std::string& value : values) {
    result.push_back(value);
  }
  return result;
}

struct RespSummary {
  std::optional<RespValue> result;
  bool exception = false;
};

Task<void> RunMGet(
    raftkv::EventLoop* loop,
    ScatterGather* scatter,
    const std::vector<std::string>& keys,
    RespSummary* summary) {
  try {
    summary->result.emplace(
        co_await scatter->ExecuteMGet(Views(keys)));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

Task<void> RunMSet(
    raftkv::EventLoop* loop,
    ScatterGather* scatter,
    const std::vector<KvKeyValue>& entries,
    RespSummary* summary) {
  try {
    summary->result.emplace(
        co_await scatter->ExecuteMSet(entries));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct ScanSummary {
  std::optional<RespValue> result;
  bool exception = false;
};

struct DoubleScanSummary {
  std::optional<RespValue> first;
  std::optional<RespValue> second;
  bool exception = false;
};

Task<void> RunScan(
    raftkv::EventLoop* loop,
    ScatterGather* scatter,
    std::string start,
    std::string end,
    std::size_t limit,
    ScanSummary* summary) {
  try {
    summary->result.emplace(
        co_await scatter->ExecuteScan(start, end, limit));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

Task<void> RunTwoScans(
    raftkv::EventLoop* loop,
    ScatterGather* scatter,
    DoubleScanSummary* summary) {
  try {
    summary->first.emplace(
        co_await scatter->ExecuteScan("g005", "s005", 100));
    summary->second.emplace(
        co_await scatter->ExecuteScan("", "", 17));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct BackendScanPagesSummary {
  std::optional<StatusOr<KvScanResult>> first;
  std::optional<StatusOr<KvScanResult>> second;
  bool exception = false;
};

Task<void> RunBackendScanPages(
    raftkv::EventLoop* loop,
    KvBackendClient* backend,
    BackendScanPagesSummary* summary) {
  try {
    summary->first.emplace(
        co_await backend->ExecuteScan("a000", "", 7));
    if (summary->first->ok() &&
        summary->first->value().next_key.has_value()) {
      summary->second.emplace(co_await backend->ExecuteScan(
          *summary->first->value().next_key, "", 7));
    }
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

void StartDriver(raftkv::EventLoop* loop,
                 Task<void> driver,
                 bool* timed_out,
                 uint64_t timeout_ms = 10000) {
  loop->QueueInLoop([&driver] { driver.Resume(); });
  loop->RunAfter(timeout_ms, [loop, timed_out] {
    *timed_out = true;
    loop->Quit();
  });
  loop->Loop();
}

TEST(ScatterGatherTest, MGetHundredKeysPreservesRequestOrder) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());
  PopulateCluster(&cluster);

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  ScatterGather scatter(&backend);

  std::vector<std::string> keys = AllKeys();
  keys.insert(keys.begin() + 37, "nmissing");
  std::reverse(keys.begin(), keys.end());
  RespSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunMGet(&loop, &scatter, keys, &summary), &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_EQ(summary.result->type, RespType::kArray);
  ASSERT_EQ(summary.result->elements.size(), keys.size());
  for (std::size_t index = 0; index < keys.size(); ++index) {
    const RespValue& value = summary.result->elements[index];
    if (keys[index] == "nmissing") {
      EXPECT_EQ(value.type, RespType::kNull);
    } else {
      EXPECT_EQ(value.type, RespType::kBulkString);
      EXPECT_EQ(value.text, ValueFor(keys[index]));
    }
  }
}

TEST(ScatterGatherTest, MSetHundredKeysAcrossFiveShards) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  ScatterGather scatter(&backend);

  std::vector<KvKeyValue> entries;
  for (const std::string& key : AllKeys()) {
    entries.push_back(KvKeyValue{key, ValueFor(key)});
  }
  RespSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunMSet(&loop, &scatter, entries, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  EXPECT_EQ(summary.result->type, RespType::kSimpleString);
  EXPECT_EQ(summary.result->text, "OK");
  for (std::size_t shard = 0; shard < kShardCount; ++shard) {
    EXPECT_EQ(cluster.state(shard)->put_count, kKeysPerShard);
  }
  EXPECT_EQ(
      cluster.state(0)->values.at("a019"), "value:a019");
  EXPECT_EQ(
      cluster.state(4)->values.at("w019"), "value:w019");
}

TEST(ScatterGatherTest, ScanHundredKeysAcrossFiveRegions) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());
  PopulateCluster(&cluster);

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  ScatterGather scatter(&backend);

  ScanSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop,
      RunScan(&loop, &scatter, "", "", 1000, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  ASSERT_EQ(summary.result->type, RespType::kArray);
  ASSERT_EQ(summary.result->elements.size(), 100U);
  const std::vector<std::string> expected = AllKeys();
  for (std::size_t index = 0; index < expected.size(); ++index) {
    EXPECT_EQ(summary.result->elements[index].text,
              expected[index]);
  }
  for (std::size_t shard = 0; shard < kShardCount; ++shard) {
    EXPECT_GE(cluster.state(shard)->scan_count, 1U);
  }
}

TEST(ScatterGatherTest, ScanHonorsRangeAndLimit) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());
  PopulateCluster(&cluster);

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  ScatterGather scatter(&backend);

  DoubleScanSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunTwoScans(&loop, &scatter, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.first.has_value());
  ASSERT_TRUE(summary.second.has_value());
  const std::vector<std::string> expected = {
      "g005", "g006", "g007", "g008", "g009",
      "g010", "g011", "g012", "g013", "g014",
      "g015", "g016", "g017", "g018", "g019",
      "m000", "m001", "m002", "m003", "m004",
      "m005", "m006", "m007", "m008", "m009",
      "m010", "m011", "m012", "m013", "m014",
      "m015", "m016", "m017", "m018", "m019",
      "s000", "s001", "s002", "s003", "s004"};
  ASSERT_EQ(summary.first->elements.size(), expected.size());
  for (std::size_t index = 0; index < expected.size(); ++index) {
    EXPECT_EQ(summary.first->elements[index].text,
              expected[index]);
  }

  ASSERT_EQ(summary.second->elements.size(), 17U);
  EXPECT_EQ(summary.second->elements.front().text, "a000");
  EXPECT_EQ(summary.second->elements.back().text, "a016");
}

TEST(ScatterGatherTest, BackendScanPaginatesWithinRegion) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());
  PopulateCluster(&cluster);

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  BackendScanPagesSummary summary;
  bool timed_out = false;
  StartDriver(
      &loop, RunBackendScanPages(&loop, &backend, &summary),
      &timed_out);

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.first.has_value());
  ASSERT_TRUE(summary.first->ok());
  ASSERT_EQ(summary.first->value().entries.size(), 7U);
  EXPECT_TRUE(summary.first->value().has_more);
  ASSERT_TRUE(summary.first->value().next_key.has_value());
  EXPECT_EQ(*summary.first->value().next_key, "a007");

  ASSERT_TRUE(summary.second.has_value());
  ASSERT_TRUE(summary.second->ok());
  ASSERT_EQ(summary.second->value().entries.size(), 7U);
  EXPECT_EQ(summary.second->value().entries.front().key, "a007");
}

TEST(ScatterGatherTest, RejectsInvalidScanArguments) {
  raftkv::EventLoop loop;
  FiveShardCluster cluster(&loop);
  ASSERT_TRUE(cluster.Start());

  PdClient pd_client(
      &loop, MakePdOptions(Endpoint(cluster.pd_port())));
  RegionCache cache(&loop, &pd_client);
  KvBackendClient backend(&loop, &cache, MakeBackendOptions());
  ScatterGather scatter(&backend);

  ScanSummary invalid_range;
  bool range_timeout = false;
  StartDriver(
      &loop,
      RunScan(&loop, &scatter, "z", "a", 10, &invalid_range),
      &range_timeout);
  ASSERT_FALSE(range_timeout);
  ASSERT_FALSE(invalid_range.exception);
  ASSERT_TRUE(invalid_range.result.has_value());
  EXPECT_EQ(invalid_range.result->type, RespType::kError);

  ScanSummary zero_limit;
  bool limit_timeout = false;
  StartDriver(
      &loop,
      RunScan(&loop, &scatter, "", "", 0, &zero_limit),
      &limit_timeout);
  ASSERT_FALSE(limit_timeout);
  ASSERT_FALSE(zero_limit.exception);
  ASSERT_TRUE(zero_limit.result.has_value());
  EXPECT_EQ(zero_limit.result->type, RespType::kError);
}

TEST(ScatterGatherTest, RejectsNullBackend) {
  EXPECT_THROW(ScatterGather(nullptr), std::invalid_argument);
}

}  // namespace
}  // namespace raftproxy
