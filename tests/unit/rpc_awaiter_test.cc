#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "rpc_kv.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/coro/when_all.h"
#include "raftproxy/storage_client/rpc_awaiter.h"

namespace raftproxy {
namespace {

constexpr uint32_t kEchoMethod = 701;
constexpr uint32_t kErrorMethod = 702;
constexpr uint32_t kTimeoutMethod = 703;

std::string KeyFor(std::size_t index) {
  return "key-" + std::to_string(index);
}

void RunWhenConnected(raftkv::EventLoop* loop,
                      raftkv::RpcClient* client,
                      std::function<void()> action) {
  auto timer = std::make_shared<raftkv::TimerId>(0);
  *timer = loop->RunEvery(
      5, [loop, client, timer, action = std::move(action)]() mutable {
        if (!client->Connected()) {
          return;
        }
        loop->CancelTimer(*timer);
        action();
      });
}

Task<StatusOr<raftkv::proto::KvGetResponse>> CallKey(
    raftkv::RpcClient* client, std::size_t index) {
  raftkv::proto::KvGetRequest request;
  request.set_key(KeyFor(index));
  request.set_linearizable(true);
  co_return co_await CoCall<raftkv::proto::KvGetResponse>(
      client, kEchoMethod, request, 5000);
}

struct ConcurrentSummary {
  std::size_t completed = 0;
  bool correct = true;
  bool exception = false;
};

Task<void> RunConcurrentCalls(raftkv::EventLoop* loop,
                              raftkv::RpcClient* client,
                              std::size_t call_count,
                              ConcurrentSummary* summary) {
  try {
    std::vector<Task<StatusOr<raftkv::proto::KvGetResponse>>> calls;
    calls.reserve(call_count);
    for (std::size_t index = 0; index < call_count; ++index) {
      calls.push_back(CallKey(client, index));
    }

    std::vector<StatusOr<raftkv::proto::KvGetResponse>> responses =
        co_await WhenAll(std::move(calls));
    summary->completed = responses.size();
    for (std::size_t index = 0; index < responses.size(); ++index) {
      if (!responses[index].ok()) {
        summary->correct = false;
        continue;
      }
      const raftkv::proto::KvGetResponse& response =
          responses[index].value();
      if (response.status() != raftkv::proto::STATUS_CODE_OK ||
          response.value() != KeyFor(index)) {
        summary->correct = false;
      }
    }
  } catch (...) {
    summary->exception = true;
  }
  loop->Quit();
}

Task<void> AwaitError(
    raftkv::EventLoop* loop,
    raftkv::RpcClient* client,
    std::optional<StatusOr<raftkv::proto::KvGetResponse>>* output) {
  raftkv::proto::KvGetRequest request;
  request.set_key("error-key");
  output->emplace(co_await CoCall<raftkv::proto::KvGetResponse>(
      client, kErrorMethod, request, 2000));
  loop->Quit();
}

Task<void> AwaitTimeout(
    raftkv::EventLoop* loop,
    raftkv::RpcClient* client,
    std::optional<StatusOr<raftkv::proto::KvGetResponse>>* output) {
  raftkv::proto::KvGetRequest request;
  request.set_key("timeout-key");
  output->emplace(co_await CoCall<raftkv::proto::KvGetResponse>(
      client, kTimeoutMethod, request, 20));
  loop->Quit();
}

TEST(StatusOrTest, StoresValueAndStatus) {
  StatusOr<int> success(42);
  ASSERT_TRUE(success.ok());
  EXPECT_TRUE(success.status().ok());
  EXPECT_EQ(success.value(), 42);

  StatusOr<int> failure(raftkv::Status::NotLeader("leader moved"));
  EXPECT_FALSE(failure.ok());
  EXPECT_EQ(failure.status().code(), raftkv::Code::kNotLeader);
  EXPECT_THROW(failure.value(), std::logic_error);
  EXPECT_THROW(StatusOr<int>(raftkv::Status::OK()),
               std::invalid_argument);
}

TEST(StatusOrTest, SupportsMoveOnlyValues) {
  StatusOr<std::unique_ptr<int>> result(
      std::make_unique<int>(9));
  ASSERT_TRUE(result.ok());

  std::unique_ptr<int> value = std::move(result).value();

  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, 9);
}

TEST(RpcAwaiterTest, CompletesOneThousandConcurrentCalls) {
  constexpr std::size_t kCallCount = 1000;

  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "rpc-awaiter-echo-server", 0);
  ASSERT_TRUE(server.RegisterMethod(
      kEchoMethod,
      [&loop](const raftkv::RpcFrame& frame,
              raftkv::RpcReplyCallback done) {
        raftkv::proto::KvGetRequest request;
        if (!request.ParseFromString(frame.payload)) {
          done(raftkv::Status::InvalidArgument(
                   "invalid get request"),
               nullptr);
          return;
        }

        auto response =
            std::make_shared<raftkv::proto::KvGetResponse>();
        response->set_status(raftkv::proto::STATUS_CODE_OK);
        response->set_value(request.key());
        loop.RunAfter(
            1, [done = std::move(done), response]() mutable {
              done(raftkv::Status::OK(), response.get());
            });
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  raftkv::RpcClient client(
      &loop, "rpc-awaiter-echo-client", "127.0.0.1",
      server.Port());
  ConcurrentSummary summary;
  Task<void> driver =
      RunConcurrentCalls(&loop, &client, kCallCount, &summary);
  bool timed_out = false;

  RunWhenConnected(&loop, &client, [&] { driver.Resume(); });
  loop.RunAfter(10000, [&] {
    timed_out = true;
    loop.Quit();
  });
  client.Connect();
  loop.Loop();

  client.Disconnect();
  server.Stop();
  ASSERT_FALSE(timed_out);
  ASSERT_FALSE(summary.exception);
  EXPECT_EQ(summary.completed, kCallCount);
  EXPECT_TRUE(summary.correct);
}

TEST(RpcAwaiterTest, ReturnsRemoteErrorStatus) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "rpc-awaiter-error-server", 0);
  ASSERT_TRUE(server.RegisterMethod(
      kErrorMethod,
      [](const raftkv::RpcFrame&, raftkv::RpcReplyCallback done) {
        done(raftkv::Status::NotLeader("leader changed"), nullptr);
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  raftkv::RpcClient client(
      &loop, "rpc-awaiter-error-client", "127.0.0.1",
      server.Port());
  std::optional<StatusOr<raftkv::proto::KvGetResponse>> output;
  Task<void> driver = AwaitError(&loop, &client, &output);
  bool timed_out = false;

  RunWhenConnected(&loop, &client, [&] { driver.Resume(); });
  loop.RunAfter(3000, [&] {
    timed_out = true;
    loop.Quit();
  });
  client.Connect();
  loop.Loop();

  client.Disconnect();
  server.Stop();
  ASSERT_FALSE(timed_out);
  ASSERT_TRUE(output.has_value());
  EXPECT_FALSE(output->ok());
  EXPECT_EQ(output->status().code(), raftkv::Code::kNotLeader);
}

TEST(RpcAwaiterTest, ReturnsTimeoutStatus) {
  raftkv::EventLoop loop;
  raftkv::RpcServer server(&loop, "rpc-awaiter-timeout-server", 0);
  ASSERT_TRUE(server.RegisterMethod(
      kTimeoutMethod,
      [&loop](const raftkv::RpcFrame&, raftkv::RpcReplyCallback done) {
        auto response =
            std::make_shared<raftkv::proto::KvGetResponse>();
        response->set_status(raftkv::proto::STATUS_CODE_OK);
        response->set_value("late");
        loop.RunAfter(
            80, [done = std::move(done), response]() mutable {
              done(raftkv::Status::OK(), response.get());
            });
      }).ok());
  ASSERT_TRUE(server.Start().ok());

  raftkv::RpcClient client(
      &loop, "rpc-awaiter-timeout-client", "127.0.0.1",
      server.Port());
  std::optional<StatusOr<raftkv::proto::KvGetResponse>> output;
  Task<void> driver = AwaitTimeout(&loop, &client, &output);
  bool timed_out = false;

  RunWhenConnected(&loop, &client, [&] { driver.Resume(); });
  loop.RunAfter(2000, [&] {
    timed_out = true;
    loop.Quit();
  });
  client.Connect();
  loop.Loop();

  client.Disconnect();
  server.Stop();
  ASSERT_FALSE(timed_out);
  ASSERT_TRUE(output.has_value());
  EXPECT_FALSE(output->ok());
  EXPECT_EQ(output->status().code(), raftkv::Code::kTimeout);
}

TEST(RpcAwaiterTest, ReturnsInvalidArgumentForInvalidInputs) {
  raftkv::proto::KvGetRequest request;
  request.set_key("key");

  Task<StatusOr<raftkv::proto::KvGetResponse>> null_client =
      CoCall<raftkv::proto::KvGetResponse>(
          nullptr, kEchoMethod, request, 100);
  null_client.Resume();
  ASSERT_TRUE(null_client.Done());
  StatusOr<raftkv::proto::KvGetResponse> null_result =
      std::move(null_client).Result();
  EXPECT_FALSE(null_result.ok());
  EXPECT_EQ(null_result.status().code(),
            raftkv::Code::kInvalidArgument);

  raftkv::EventLoop loop;
  raftkv::RpcClient client(
      &loop, "rpc-awaiter-zero-timeout", "127.0.0.1", 1);
  Task<StatusOr<raftkv::proto::KvGetResponse>> zero_timeout =
      CoCall<raftkv::proto::KvGetResponse>(
          &client, kEchoMethod, request, 0);
  zero_timeout.Resume();
  ASSERT_TRUE(zero_timeout.Done());
  StatusOr<raftkv::proto::KvGetResponse> timeout_result =
      std::move(zero_timeout).Result();
  EXPECT_FALSE(timeout_result.ok());
  EXPECT_EQ(timeout_result.status().code(),
            raftkv::Code::kInvalidArgument);
}

}  // namespace
}  // namespace raftproxy
