#include <coroutine>
#include <exception>
#include <type_traits>
#include <utility>

#include <gtest/gtest.h>

#include "pd.pb.h"
#include "raftkv/net/buffer.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"
#include "rpc_kv.pb.h"

namespace raftproxy {
namespace {

// 最小惰性协程，用于验证编译器协程运行时和恢复流程。
class CoroutineProbe {
 public:
  struct promise_type {
    CoroutineProbe get_return_object() {
      return CoroutineProbe{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() { std::terminate(); }
  };

  explicit CoroutineProbe(std::coroutine_handle<promise_type> handle)
      : handle_(handle) {}

  CoroutineProbe(const CoroutineProbe&) = delete;
  CoroutineProbe& operator=(const CoroutineProbe&) = delete;

  CoroutineProbe(CoroutineProbe&& other) noexcept
      : handle_(std::exchange(other.handle_, {})) {}

  CoroutineProbe& operator=(CoroutineProbe&& other) noexcept {
    if (this == &other) {
      return *this;
    }
    if (handle_) {
      handle_.destroy();
    }
    handle_ = std::exchange(other.handle_, {});
    return *this;
  }

  ~CoroutineProbe() {
    if (handle_) {
      handle_.destroy();
    }
  }

  void Resume() { handle_.resume(); }

 private:
  std::coroutine_handle<promise_type> handle_;
};

CoroutineProbe RunCoroutine(bool& entered, bool& finished) {
  entered = true;
  co_await std::suspend_always{};
  finished = true;
}

TEST(CoroutineSmokeTest, StartsLazilyAndResumes) {
  bool entered = false;
  bool finished = false;

  CoroutineProbe probe = RunCoroutine(entered, finished);
  EXPECT_FALSE(entered);
  EXPECT_FALSE(finished);

  probe.Resume();
  EXPECT_TRUE(entered);
  EXPECT_FALSE(finished);

  probe.Resume();
  EXPECT_TRUE(finished);
}

TEST(DependencySmokeTest, RaftKvProtoAndNetworkRpcAreAvailable) {
  raftkv::proto::KvGetRequest request;
  request.set_key("user:42");
  request.set_linearizable(true);

  raftkv::Buffer buffer;
  buffer.Append(request.key().data(), request.key().size());

  EXPECT_EQ(request.key(), "user:42");
  EXPECT_TRUE(request.linearizable());
  EXPECT_EQ(buffer.ReadableBytes(), 7U);
  EXPECT_EQ(raftkv::kKvGetRpcMethod, 203U);
  static_assert(std::is_class_v<raftkv::RpcClient>);
}

TEST(DependencySmokeTest, RaftPdProtoAndMethodsAreAvailable) {
  raftpd::proto::GetRegionRequest request;
  request.set_key("user:42");

  raftpd::proto::GetRegionResponse response;
  response.mutable_region()->set_id(7);
  response.mutable_leader()->set_id(9);
  response.mutable_leader_store()->set_address("127.0.0.1:9001");

  EXPECT_EQ(request.key(), "user:42");
  EXPECT_EQ(response.region().id(), 7U);
  EXPECT_EQ(response.leader().id(), 9U);
  EXPECT_EQ(response.leader_store().address(), "127.0.0.1:9001");
  EXPECT_EQ(raftpd::kPdGetRegionRpcMethod, 305U);
}

}  // namespace
}  // namespace raftproxy

