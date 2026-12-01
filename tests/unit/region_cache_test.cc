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
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/coro/when_all.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/route/region_cache.h"

namespace raftproxy {
namespace {

constexpr std::size_t kConcurrentLookups = 100;

struct MockRegionState {
  bool timeout = false;
  std::size_t not_leader_responses = 0;
  uint64_t region_id = 0;
  std::string start_key;
  std::string end_key;
  uint64_t epoch_version = 0;
  std::vector<std::shared_ptr<raftpd::proto::GetRegionResponse>> responses;
};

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

void SetRoute(MockRegionState* state,
              uint64_t region_id,
              std::string start_key,
              std::string end_key,
              uint64_t epoch_version) {
  state->timeout = false;
  state->region_id = region_id;
  state->start_key = std::move(start_key);
  state->end_key = std::move(end_key);
  state->epoch_version = epoch_version;
}

void FillRoute(const MockRegionState& state,
               raftpd::proto::GetRegionResponse* response) {
  raftpd::proto::Region* region = response->mutable_region();
  region->set_id(state.region_id);
  region->set_start_key(state.start_key);
  region->set_end_key(state.end_key);
  region->mutable_epoch()->set_conf_ver(1);
  region->mutable_epoch()->set_version(state.epoch_version);
  response->mutable_leader()->set_id(7);
  response->mutable_leader()->set_store_id(9);
  response->mutable_leader_store()->set_id(9);
  response->mutable_leader_store()->set_address("127.0.0.1:9001");
}

raftkv::Status RegisterRegionHandler(
    raftkv::RpcServer* server,
    const std::shared_ptr<MockRegionState>& state,
    std::size_t* request_count) {
  return server->RegisterMethod(
      raftpd::kPdGetRegionRpcMethod,
      [state, request_count](const raftkv::RpcFrame&,
                             raftkv::RpcReplyCallback done) {
        ++*request_count;
        auto response =
            std::make_shared<raftpd::proto::GetRegionResponse>();
        if (state->not_leader_responses > 0) {
          --state->not_leader_responses;
          response->set_error("NotLeader: pd leader is changing");
          state->responses.push_back(response);
          done(raftkv::Status::OK(), response.get());
          return;
        }
        if (state->timeout) {
          response->set_error("Timeout: unavailable");
          state->responses.push_back(response);
          done(raftkv::Status::OK(), response.get());
          return;
        }
        FillRoute(*state, response.get());
        state->responses.push_back(response);
        done(raftkv::Status::OK(), response.get());
      });
}

Task<StatusOr<CachedRegion>> LocateOnce(RegionCache* cache,
                                        std::string key) {
  co_return co_await cache->LocateKey(key);
}

struct LocateSummary {
  std::size_t completed = 0;
  bool all_ok = true;
  bool exception = false;
};

Task<void> RunConcurrentLocates(
    raftkv::EventLoop* loop,
    RegionCache* cache,
    std::string key,
    std::size_t count,
    LocateSummary* summary) {
  try {
    std::vector<Task<StatusOr<CachedRegion>>> calls;
    calls.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
      calls.push_back(LocateOnce(cache, key));
    }

    std::vector<StatusOr<CachedRegion>> results =
        co_await WhenAll(std::move(calls));
    summary->completed = results.size();
    for (const StatusOr<CachedRegion>& result : results) {
      if (!result.ok() || result.value().region_id != 41 ||
          result.value().leader_store_id != 9) {
        summary->all_ok = false;
      }
    }
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct CacheHitSummary {
  std::optional<StatusOr<CachedRegion>> first;
  std::optional<StatusOr<CachedRegion>> second;
  bool exception = false;
};

Task<void> RunCacheHitCheck(raftkv::EventLoop* loop,
                            RegionCache* cache,
                            CacheHitSummary* summary) {
  try {
    summary->first.emplace(
        co_await cache->LocateKey("key-a"));
    summary->second.emplace(
        co_await cache->LocateKey("key-b"));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct InvalidateSummary {
  std::optional<StatusOr<CachedRegion>> first;
  std::optional<StatusOr<CachedRegion>> refreshed;
  std::optional<StatusOr<CachedRegion>> cached_again;
  bool exception = false;
};

Task<void> RunInvalidateCheck(
    raftkv::EventLoop* loop,
    RegionCache* cache,
    const std::shared_ptr<MockRegionState>& state,
    InvalidateSummary* summary) {
  try {
    summary->first.emplace(
        co_await cache->LocateKey("key"));
    SetRoute(state.get(), 42, "", "z", 2);
    summary->refreshed.emplace(
        co_await cache->InvalidateAndRefresh(41, "key"));
    summary->cached_again.emplace(
        co_await cache->LocateKey("key"));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct ErrorRetrySummary {
  std::size_t failures = 0;
  bool all_timeout = true;
  std::optional<StatusOr<CachedRegion>> retry;
  bool exception = false;
};

Task<void> RunErrorRetryCheck(
    raftkv::EventLoop* loop,
    RegionCache* cache,
    const std::shared_ptr<MockRegionState>& state,
    ErrorRetrySummary* summary) {
  try {
    std::vector<Task<StatusOr<CachedRegion>>> calls;
    calls.reserve(kConcurrentLookups);
    for (std::size_t index = 0; index < kConcurrentLookups; ++index) {
      calls.push_back(LocateOnce(cache, "missing"));
    }

    std::vector<StatusOr<CachedRegion>> results =
        co_await WhenAll(std::move(calls));
    summary->failures = results.size();
    for (const StatusOr<CachedRegion>& result : results) {
      if (result.ok() ||
          result.status().code() != raftkv::Code::kTimeout) {
        summary->all_timeout = false;
      }
    }

    SetRoute(state.get(), 43, "", "z", 3);
    summary->retry.emplace(
        co_await cache->LocateKey("missing"));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

struct SingleLocateSummary {
  std::optional<StatusOr<CachedRegion>> result;
  bool exception = false;
};

Task<void> RunSingleLocate(
    raftkv::EventLoop* loop,
    RegionCache* cache,
    std::string key,
    SingleLocateSummary* summary) {
  try {
    summary->result.emplace(co_await cache->LocateKey(key));
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

TEST(RegionCacheTest, CoalescesConcurrentMissingKeyRefresh) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "region-cache-pd", 0);
  auto state = std::make_shared<MockRegionState>();
  SetRoute(state.get(), 41, "", "z", 1);
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  LocateSummary summary;
  bool timed_out = false;
  Task<void> driver = RunConcurrentLocates(
      &loop, &cache, "hot-key", kConcurrentLookups, &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(5000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  EXPECT_FALSE(timed_out);
  EXPECT_FALSE(summary.exception);
  EXPECT_EQ(summary.completed, kConcurrentLookups);
  EXPECT_TRUE(summary.all_ok);
  EXPECT_EQ(request_count, 1U);

  server.Stop();
}

TEST(RegionCacheTest, ReusesCachedRouteBeforePdRefresh) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "region-cache-hit-pd", 0);
  auto state = std::make_shared<MockRegionState>();
  SetRoute(state.get(), 41, "", "z", 1);
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  CacheHitSummary summary;
  bool timed_out = false;
  Task<void> driver = RunCacheHitCheck(&loop, &cache, &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.first.has_value());
  ASSERT_TRUE(summary.second.has_value());
  EXPECT_TRUE(summary.first->ok());
  EXPECT_TRUE(summary.second->ok());
  EXPECT_EQ(summary.second->value().region_id, 41U);
  EXPECT_EQ(request_count, 1U);

  server.Stop();
}

TEST(RegionCacheTest, RetriesPdLeaderTransition) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(
      &loop, "region-cache-pd-transition", 0);
  auto state = std::make_shared<MockRegionState>();
  SetRoute(state.get(), 45, "", "z", 1);
  state->not_leader_responses = 2;
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  SingleLocateSummary summary;
  bool timed_out = false;
  Task<void> driver = RunSingleLocate(
      &loop, &cache, "transition-key", &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  EXPECT_TRUE(summary.result->ok());
  EXPECT_EQ(summary.result->value().region_id, 45U);
  EXPECT_EQ(request_count, 3U);

  server.Stop();
}

TEST(RegionCacheTest, InvalidatesAndRefreshesStaleRoute) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "region-cache-invalidate-pd", 0);
  auto state = std::make_shared<MockRegionState>();
  SetRoute(state.get(), 41, "", "z", 1);
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  InvalidateSummary summary;
  bool timed_out = false;
  Task<void> driver =
      RunInvalidateCheck(&loop, &cache, state, &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.first.has_value());
  ASSERT_TRUE(summary.refreshed.has_value());
  ASSERT_TRUE(summary.cached_again.has_value());
  EXPECT_TRUE(summary.first->ok());
  EXPECT_TRUE(summary.refreshed->ok());
  EXPECT_TRUE(summary.cached_again->ok());
  EXPECT_EQ(summary.first->value().region_id, 41U);
  EXPECT_EQ(summary.refreshed->value().region_id, 42U);
  EXPECT_EQ(summary.cached_again->value().region_id, 42U);
  EXPECT_EQ(request_count, 2U);

  server.Stop();
}

TEST(RegionCacheTest, SharesRefreshErrorAndAllowsLaterRetry) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "region-cache-error-pd", 0);
  auto state = std::make_shared<MockRegionState>();
  state->timeout = true;
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  ErrorRetrySummary summary;
  bool timed_out = false;
  Task<void> driver =
      RunErrorRetryCheck(&loop, &cache, state, &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(5000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  EXPECT_EQ(summary.failures, kConcurrentLookups);
  EXPECT_TRUE(summary.all_timeout);
  ASSERT_TRUE(summary.retry.has_value());
  EXPECT_TRUE(summary.retry->ok());
  EXPECT_EQ(summary.retry->value().region_id, 43U);
  EXPECT_EQ(request_count, 2U);

  server.Stop();
}

TEST(RegionCacheTest, RejectsInvalidRouteAndArguments) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "region-cache-invalid-pd", 0);
  auto state = std::make_shared<MockRegionState>();
  SetRoute(state.get(), 44, "z", "a", 1);
  std::size_t request_count = 0;
  ASSERT_TRUE(RegisterRegionHandler(
      &server, state, &request_count).ok());
  ASSERT_TRUE(server.Start().ok());

  PdClient pd_client(&loop, MakeOptions(Endpoint(server.Port())));
  RegionCache cache(&loop, &pd_client);
  EXPECT_THROW(RegionCache(nullptr, &pd_client), std::invalid_argument);
  EXPECT_THROW(RegionCache(&loop, nullptr), std::invalid_argument);

  Task<StatusOr<CachedRegion>> invalidate =
      cache.InvalidateAndRefresh(0, "key");
  invalidate.Resume();
  ASSERT_TRUE(invalidate.Done());
  StatusOr<CachedRegion> invalidate_result =
      std::move(invalidate).Result();
  EXPECT_FALSE(invalidate_result.ok());
  EXPECT_EQ(invalidate_result.status().code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(request_count, 0U);

  SingleLocateSummary summary;
  bool timed_out = false;
  Task<void> driver =
      RunSingleLocate(&loop, &cache, "m", &summary);
  loop.QueueInLoop([&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  loop.Loop();

  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  ASSERT_TRUE(summary.result.has_value());
  EXPECT_FALSE(summary.result->ok());
  EXPECT_EQ(summary.result->status().code(),
            raftkv::Code::kCorruption);
  EXPECT_EQ(request_count, 1U);

  server.Stop();
}

}  // namespace
}  // namespace raftproxy
