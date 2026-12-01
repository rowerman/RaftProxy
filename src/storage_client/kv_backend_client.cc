#include "raftproxy/storage_client/kv_backend_client.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>

#include "rpc_kv.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftproxy/coro/executor.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/storage_client/rpc_awaiter.h"

namespace raftproxy {
namespace {

struct Endpoint {
  std::string host;
  uint16_t port = 0;
};

struct KvCall {
  KvOperation operation;
  std::string key;
  std::string value;
  bool linearizable = true;
  uint64_t client_id = 0;
  uint64_t sequence = 0;
};

std::optional<Endpoint> ParseEndpoint(std::string_view value) {
  const std::size_t separator = value.rfind(':');
  if (separator == std::string_view::npos || separator == 0 ||
      separator + 1 == value.size()) {
    return std::nullopt;
  }

  uint32_t port = 0;
  const std::string_view port_text = value.substr(separator + 1);
  const auto [end, error] = std::from_chars(
      port_text.data(), port_text.data() + port_text.size(), port);
  if (error != std::errc{} ||
      end != port_text.data() + port_text.size() ||
      port == 0 || port > 65535) {
    return std::nullopt;
  }
  return Endpoint{std::string(value.substr(0, separator)),
                  static_cast<uint16_t>(port)};
}

uint64_t MakeClientId() {
  static std::atomic<uint64_t> counter{1};
  const uint64_t now = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
  uint64_t value = (now << 16) ^ counter.fetch_add(1);
  return value == 0 ? 1 : value;
}

KvResponseStatus ToKvResponseStatus(
    raftkv::proto::StatusCode status) {
  switch (status) {
    case raftkv::proto::STATUS_CODE_OK:
      return KvResponseStatus::kOk;
    case raftkv::proto::STATUS_CODE_NOT_FOUND:
      return KvResponseStatus::kNotFound;
    case raftkv::proto::STATUS_CODE_NOT_LEADER:
      return KvResponseStatus::kNotLeader;
    case raftkv::proto::STATUS_CODE_TIMEOUT:
      return KvResponseStatus::kTimeout;
    case raftkv::proto::STATUS_CODE_INTERNAL:
      return KvResponseStatus::kInternal;
    case raftkv::proto::STATUS_CODE_INVALID_ARGUMENT:
      return KvResponseStatus::kInvalidArgument;
    default:
      return KvResponseStatus::kInternal;
  }
}

template <typename Response>
KvResponse ToKvResponse(const Response& response) {
  KvResponse result;
  result.status = ToKvResponseStatus(response.status());
  result.message = response.message();
  result.leader_hint = response.leader_hint();
  return result;
}

raftkv::Status BusinessFailure(const KvResponse& response) {
  switch (response.status) {
    case KvResponseStatus::kNotLeader:
      return raftkv::Status::NotLeader(response.message);
    case KvResponseStatus::kTimeout:
      return raftkv::Status::Timeout(response.message);
    case KvResponseStatus::kInvalidArgument:
      return raftkv::Status::InvalidArgument(response.message);
    case KvResponseStatus::kInternal:
      return raftkv::Status::IOError(response.message);
    case KvResponseStatus::kOk:
    case KvResponseStatus::kNotFound:
      break;
  }
  return raftkv::Status::Corruption("RaftKV 返回了无效业务状态");
}

void ValidateOptions(const KvBackendClientOptions& options) {
  if (options.rpc_timeout_ms == 0) {
    throw std::invalid_argument("KvBackendClient 的 RPC 超时不能为 0");
  }
  if (options.max_attempts == 0) {
    throw std::invalid_argument("KvBackendClient 的最大尝试次数不能为 0");
  }
  if (options.max_backoff_ms < options.initial_backoff_ms) {
    throw std::invalid_argument(
        "KvBackendClient 的最大退避不能小于初始退避");
  }
}

}  // namespace

class KvBackendClient::Impl {
 public:
  Impl(raftkv::EventLoop* loop,
       RegionCache* region_cache,
       KvBackendClientOptions options)
      : loop_(loop),
        region_cache_(region_cache),
        options_(std::move(options)),
        client_id_(MakeClientId()),
        next_sequence_(1) {
    if (loop_ == nullptr) {
      throw std::invalid_argument("KvBackendClient 的 EventLoop 不能为空");
    }
    if (region_cache_ == nullptr) {
      throw std::invalid_argument("KvBackendClient 的 RegionCache 不能为空");
    }
    ValidateOptions(options_);
  }

  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view key,
      KvOperation operation,
      std::string_view value,
      bool linearizable) {
    if (key.empty()) {
      co_return raftkv::Status::InvalidArgument("KV Key 不能为空");
    }
    if (operation != KvOperation::kGet &&
        operation != KvOperation::kPut &&
        operation != KvOperation::kDelete) {
      co_return raftkv::Status::InvalidArgument("未知的 KV 操作");
    }

    KvCall call;
    call.operation = operation;
    call.key = std::string(key);
    call.value = operation == KvOperation::kPut
                     ? std::string(value)
                     : std::string();
    call.linearizable = linearizable;
    call.client_id = client_id_;
    call.sequence = NextSequence();

    StatusOr<CachedRegion> located =
        co_await region_cache_->LocateKey(call.key);
    if (!located.ok()) {
      co_return located.status();
    }
    CachedRegion route = std::move(located).value();

    std::string leader_override;
    uint64_t backoff_ms = options_.initial_backoff_ms;

    for (uint32_t attempt = 0;
         attempt < options_.max_attempts;
         ++attempt) {
      const bool last_attempt =
          attempt + 1 == options_.max_attempts;
      const std::string& address =
          leader_override.empty()
              ? route.leader_address
              : leader_override;

      StatusOr<StoreChannel*> store_result =
          FindOrCreateStore(address);
      if (!store_result.ok()) {
        co_return store_result.status();
      }
      StoreChannel* store = store_result.value();
      if (!store->breaker.AllowRequest()) {
        co_return raftkv::Status::Timeout(
            "RaftKV Store 熔断中: " + address);
      }

      StatusOr<KvResponse> response_result =
          co_await CallStore(store->client.get(), call);

      if (!response_result.ok()) {
        raftkv::Status status = response_result.status();
        if (status.code() == raftkv::Code::kTimeout ||
            status.code() == raftkv::Code::kIOError) {
          store->breaker.RecordFailure();
        }
        if (last_attempt) {
          co_return status;
        }

        switch (status.code()) {
          case raftkv::Code::kNotLeader: {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, call.key);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
            break;
          }
          case raftkv::Code::kTimeout:
          case raftkv::Code::kIOError:
            break;
          case raftkv::Code::kOk:
          case raftkv::Code::kNotFound:
          case raftkv::Code::kCorruption:
          case raftkv::Code::kInvalidArgument:
            co_return status;
        }

        co_await AsyncSleep(loop_, backoff_ms);
        backoff_ms = NextBackoff(backoff_ms);
        continue;
      }

      KvResponse response = std::move(response_result).value();
      switch (response.status) {
        case KvResponseStatus::kOk:
        case KvResponseStatus::kNotFound:
          store->breaker.RecordSuccess();
          co_return response;

        case KvResponseStatus::kNotLeader: {
          store->breaker.RecordSuccess();
          if (last_attempt) {
            co_return BusinessFailure(response);
          }

          if (!response.leader_hint.empty() &&
              ParseEndpoint(response.leader_hint).has_value()) {
            leader_override = response.leader_hint;
          } else {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, call.key);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
          }
          break;
        }

        case KvResponseStatus::kTimeout:
          store->breaker.RecordFailure();
          if (last_attempt) {
            co_return BusinessFailure(response);
          }
          break;

        case KvResponseStatus::kInvalidArgument:
        case KvResponseStatus::kInternal:
          store->breaker.RecordSuccess();
          co_return BusinessFailure(response);
      }

      co_await AsyncSleep(loop_, backoff_ms);
      backoff_ms = NextBackoff(backoff_ms);
    }

    co_return raftkv::Status::Timeout("RaftKV 重试次数已耗尽");
  }

 private:
  struct StoreChannel {
    std::string address;
    std::unique_ptr<raftkv::RpcClient> client;
    CircuitBreaker breaker;

    StoreChannel(raftkv::EventLoop* loop,
                 std::string address_value,
                 Endpoint endpoint,
                 CircuitBreakerOptions breaker_options)
        : address(std::move(address_value)),
          client(std::make_unique<raftkv::RpcClient>(
              loop, "raftproxy-kv-" + address,
              std::move(endpoint.host), endpoint.port)),
          breaker(std::move(breaker_options)) {
      client->Connect();
    }
  };

  uint64_t NextSequence() {
    uint64_t sequence = next_sequence_.fetch_add(1);
    while (sequence == 0) {
      sequence = next_sequence_.fetch_add(1);
    }
    return sequence;
  }

  uint64_t NextBackoff(uint64_t current) const {
    if (current == 0) {
      return options_.initial_backoff_ms;
    }
    if (current > options_.max_backoff_ms / 2) {
      return options_.max_backoff_ms;
    }
    return std::min(current * 2, options_.max_backoff_ms);
  }

  StatusOr<StoreChannel*> FindOrCreateStore(
      std::string_view address) {
    auto iterator = stores_.find(std::string(address));
    if (iterator != stores_.end()) {
      return iterator->second.get();
    }

    std::optional<Endpoint> endpoint = ParseEndpoint(address);
    if (!endpoint.has_value()) {
      return raftkv::Status::InvalidArgument(
          "RaftKV Store 地址必须为 host:port");
    }

    std::string key(address);
    auto store = std::make_unique<StoreChannel>(
        loop_, key, std::move(*endpoint),
        options_.circuit_breaker);
    StoreChannel* raw = store.get();
    stores_.emplace(std::move(key), std::move(store));
    return raw;
  }

  Task<StatusOr<CachedRegion>> RefreshRoute(
      uint64_t region_id, std::string_view key) {
    co_return co_await region_cache_->InvalidateAndRefresh(
        region_id, key);
  }

  Task<bool> WaitUntilConnected(raftkv::RpcClient* client) {
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(options_.rpc_timeout_ms);
    while (!client->Connected()) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        co_return false;
      }
      const auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              deadline - now);
      co_await AsyncSleep(
          loop_,
          static_cast<uint64_t>(std::min<int64_t>(
              1, std::max<int64_t>(0, remaining.count()))));
    }
    co_return true;
  }

  Task<StatusOr<KvResponse>> CallStore(
      raftkv::RpcClient* client, const KvCall& call) {
    if (!co_await WaitUntilConnected(client)) {
      co_return raftkv::Status::Timeout(
          "RaftKV Store 连接超时");
    }

    if (call.operation == KvOperation::kGet) {
      raftkv::proto::KvGetRequest request;
      request.set_key(call.key);
      request.set_linearizable(call.linearizable);
      request.set_read_mode(
          call.linearizable
              ? raftkv::proto::KV_READ_MODE_READ_INDEX
              : raftkv::proto::KV_READ_MODE_LOCAL);
      StatusOr<raftkv::proto::KvGetResponse> response =
          co_await CoCall<raftkv::proto::KvGetResponse>(
              client, raftkv::kKvGetRpcMethod, request,
              options_.rpc_timeout_ms);
      if (!response.ok()) {
        co_return response.status();
      }
      KvResponse result = ToKvResponse(response.value());
      result.value = response.value().value();
      co_return result;
    }

    if (call.operation == KvOperation::kPut) {
      raftkv::proto::KvPutRequest request;
      request.set_client_id(call.client_id);
      request.set_seq_num(call.sequence);
      request.set_key(call.key);
      request.set_value(call.value);
      StatusOr<raftkv::proto::KvPutResponse> response =
          co_await CoCall<raftkv::proto::KvPutResponse>(
              client, raftkv::kKvPutRpcMethod, request,
              options_.rpc_timeout_ms);
      if (!response.ok()) {
        co_return response.status();
      }
      co_return ToKvResponse(response.value());
    }

    raftkv::proto::KvDeleteRequest request;
    request.set_client_id(call.client_id);
    request.set_seq_num(call.sequence);
    request.set_key(call.key);
    StatusOr<raftkv::proto::KvDeleteResponse> response =
        co_await CoCall<raftkv::proto::KvDeleteResponse>(
            client, raftkv::kKvDeleteRpcMethod, request,
            options_.rpc_timeout_ms);
    if (!response.ok()) {
      co_return response.status();
    }
    co_return ToKvResponse(response.value());
  }

  raftkv::EventLoop* loop_;
  RegionCache* region_cache_;
  KvBackendClientOptions options_;
  uint64_t client_id_;
  std::atomic<uint64_t> next_sequence_;
  std::unordered_map<std::string, std::unique_ptr<StoreChannel>>
      stores_;
};

KvBackendClient::KvBackendClient(
    raftkv::EventLoop* loop,
    RegionCache* region_cache,
    KvBackendClientOptions options)
    : impl_(std::make_unique<Impl>(
          loop, region_cache, std::move(options))) {}

KvBackendClient::~KvBackendClient() = default;

Task<StatusOr<KvResponse>> KvBackendClient::ExecuteOnKey(
    std::string_view key,
    KvOperation operation,
    std::string_view value,
    bool linearizable) {
  co_return co_await impl_->ExecuteOnKey(
      key, operation, value, linearizable);
}

}  // namespace raftproxy
