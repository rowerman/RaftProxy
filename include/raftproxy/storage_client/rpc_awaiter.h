#ifndef RAFTPROXY_STORAGE_CLIENT_RPC_AWAITER_H_
#define RAFTPROXY_STORAGE_CLIENT_RPC_AWAITER_H_

#include <coroutine>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "raftkv/rpc/rpc_client.h"
#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"

namespace raftproxy {

// 将一次 RpcClient 回调转换为协程可等待操作。
// 等待方必须运行在 client 所属 EventLoop 线程。
template <typename RespMsg>
class RpcAwaiter {
  static_assert(
      std::is_base_of_v<google::protobuf::Message, RespMsg>);

 public:
  RpcAwaiter(raftkv::RpcClient* client,
             uint32_t method_id,
             const google::protobuf::Message& request,
             uint64_t timeout_ms)
      : state_(std::make_shared<State>()),
        client_(client),
        method_id_(method_id),
        request_(request),
        timeout_ms_(timeout_ms) {
    if (client_ == nullptr) {
      state_->result.emplace(raftkv::Status::InvalidArgument(
          "RpcClient 不能为空"));
    }
  }

  RpcAwaiter(const RpcAwaiter&) = delete;
  RpcAwaiter& operator=(const RpcAwaiter&) = delete;

  // RPC 未完成时标记共享状态，防止迟到回调恢复已销毁协程。
  ~RpcAwaiter() { state_->abandoned = true; }

  bool await_ready() const noexcept {
    return state_->result.has_value();
  }

  bool await_suspend(std::coroutine_handle<> continuation) {
    state_->continuation = continuation;
    const std::shared_ptr<State> state = state_;
    client_->Call(
        method_id_, request_,
        [state](raftkv::Status status,
                const raftkv::RpcFrame& frame) {
          Complete(state, std::move(status), frame);
        },
        timeout_ms_);

    // Call 可能因参数错误同步完成；此时无需真正挂起。
    if (state_->result.has_value()) {
      return false;
    }
    state_->suspended = true;
    return true;
  }

  StatusOr<RespMsg> await_resume() {
    if (!state_->result.has_value()) {
      throw std::logic_error("RpcAwaiter 没有完成结果");
    }
    return std::move(*state_->result);
  }

 private:
  struct State {
    std::optional<StatusOr<RespMsg>> result;
    std::coroutine_handle<> continuation;
    bool suspended = false;
    bool abandoned = false;
  };

  static void Complete(const std::shared_ptr<State>& state,
                       raftkv::Status status,
                       const raftkv::RpcFrame& frame) {
    if (state->abandoned) {
      return;
    }

    if (status.ok()) {
      if (frame.msg_type !=
          static_cast<uint8_t>(raftkv::RpcMessageType::kResponse)) {
        status = raftkv::Status::Corruption(
            "RPC 成功状态缺少响应帧");
      } else {
        RespMsg response;
        if (!response.ParseFromString(frame.payload)) {
          status = raftkv::Status::Corruption(
              "RPC 响应反序列化失败");
        } else {
          state->result.emplace(std::move(response));
        }
      }
    }

    if (!state->result.has_value()) {
      state->result.emplace(std::move(status));
    }

    if (state->suspended) {
      const std::coroutine_handle<> continuation =
          std::exchange(state->continuation, {});
      if (continuation) {
        continuation.resume();
      }
    }
  }

  std::shared_ptr<State> state_;
  raftkv::RpcClient* client_;
  uint32_t method_id_;
  const google::protobuf::Message& request_;
  uint64_t timeout_ms_;
};

// 在协程中调用一次 RPC。
template <typename RespMsg, typename ReqMsg>
Task<StatusOr<RespMsg>> CoCall(raftkv::RpcClient* client,
                               uint32_t method_id,
                               const ReqMsg& request,
                               uint64_t timeout_ms) {
  static_assert(
      std::is_base_of_v<google::protobuf::Message, ReqMsg>);
  if (client == nullptr) {
    co_return StatusOr<RespMsg>(raftkv::Status::InvalidArgument(
        "RpcClient 不能为空"));
  }
  co_return co_await RpcAwaiter<RespMsg>(
      client, method_id, request, timeout_ms);
}

}  // namespace raftproxy

#endif  // RAFTPROXY_STORAGE_CLIENT_RPC_AWAITER_H_
