#include "raftproxy/storage_client/kv_backend_client.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <coroutine>
#include <deque>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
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
    case KvResponseStatus::kNotFound:
      return raftkv::Status::NotFound(response.message);
    case KvResponseStatus::kNotLeader:
      return raftkv::Status::NotLeader(response.message);
    case KvResponseStatus::kTimeout:
      return raftkv::Status::Timeout(response.message);
    case KvResponseStatus::kInvalidArgument:
      return raftkv::Status::InvalidArgument(response.message);
    case KvResponseStatus::kInternal:
      return raftkv::Status::IOError(response.message);
    case KvResponseStatus::kOk:
      break;
  }
  return raftkv::Status::Corruption("RaftKV 返回了无效业务状态");
}

std::optional<std::string> NextKeyAfter(std::string_view key) {
  std::string next(key);
  for (std::size_t index = next.size(); index > 0; --index) {
    const unsigned char byte =
        static_cast<unsigned char>(next[index - 1]);
    if (byte == 0xff) {
      continue;
    }
    next[index - 1] = static_cast<char>(byte + 1);
    next.resize(index);
    return next;
  }
  return std::nullopt;
}

bool KeyInRegion(
    std::string_view key, const CachedRegion& route) {
  return (route.start_key.empty() ||
          key >= route.start_key) &&
         (route.end_key.empty() ||
          key < route.end_key);
}

// RaftKV 会话要求序号递增，同一 client_id 的写 RPC 必须串行发送。
class WriteGate {
 public:
  explicit WriteGate(raftkv::EventLoop* loop) : loop_(loop) {}

  class Awaiter {
   public:
    explicit Awaiter(WriteGate& gate) : gate_(gate) {}

    bool await_ready() const noexcept {
      if (gate_.locked_) {
        return false;
      }
      gate_.locked_ = true;
      return true;
    }

    void await_suspend(std::coroutine_handle<> waiter) noexcept {
      gate_.waiters_.push_back(waiter);
    }

    void await_resume() const noexcept {}

   private:
    WriteGate& gate_;
  };

  Awaiter Acquire() noexcept { return Awaiter(*this); }

  void Release() noexcept {
    if (waiters_.empty()) {
      locked_ = false;
      return;
    }
    std::coroutine_handle<> next = waiters_.front();
    waiters_.pop_front();
    loop_->RunInLoop([next] { next.resume(); });
  }

 private:
  raftkv::EventLoop* loop_;
  bool locked_{false};
  std::deque<std::coroutine_handle<>> waiters_;
};

class WriteGateGuard {
 public:
  explicit WriteGateGuard(WriteGate* gate) : gate_(gate) {}
  ~WriteGateGuard() {
    if (gate_ != nullptr) {
      gate_->Release();
    }
  }

  WriteGateGuard(const WriteGateGuard&) = delete;
  WriteGateGuard& operator=(const WriteGateGuard&) = delete;

 private:
  WriteGate* gate_;
};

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

raftkv::Status ValidateBatchWrites(
    const std::vector<KvWriteEntry>& writes) {
  if (writes.empty() ||
      writes.size() > kMaxKvBatchWriteEntries) {
    return raftkv::Status::InvalidArgument(
        "RaftKV BatchWrite 数量必须在 1 到 1024 之间");
  }
  std::unordered_set<std::string> keys;
  for (const KvWriteEntry& write : writes) {
    if (write.operation != KvOperation::kPut &&
        write.operation != KvOperation::kDelete) {
      return raftkv::Status::InvalidArgument(
          "BatchWrite 只允许 Put 或 Delete");
    }
    if (write.key.empty()) {
      return raftkv::Status::InvalidArgument(
          "BatchWrite Key 不能为空");
    }
    if (write.operation == KvOperation::kDelete &&
        !write.value.empty()) {
      return raftkv::Status::InvalidArgument(
          "BatchWrite Delete 不能携带 value");
    }
    if (!keys.insert(write.key).second) {
      return raftkv::Status::InvalidArgument(
          "BatchWrite 不允许重复 Key");
    }
  }
  return raftkv::Status::OK();
}

raftkv::Status ValidateConditions(
    const std::vector<KvCondition>& conditions) {
  if (conditions.empty() ||
      conditions.size() > kMaxKvWriteConditions) {
    return raftkv::Status::InvalidArgument(
        "RaftKV 条件数量必须在 1 到 2048 之间");
  }
  for (const KvCondition& condition : conditions) {
    if (condition.key.empty()) {
      return raftkv::Status::InvalidArgument(
          "RaftKV 条件 Key 不能为空");
    }
    switch (condition.type) {
      case KvConditionType::kKeyNotExists:
        if (!condition.end_key.empty() ||
            !condition.value.empty()) {
          return raftkv::Status::InvalidArgument(
              "Key 不存在条件包含额外字段");
        }
        break;
      case KvConditionType::kKeyEquals:
        if (!condition.end_key.empty()) {
          return raftkv::Status::InvalidArgument(
              "Key 值匹配条件包含 end_key");
        }
        break;
      case KvConditionType::kRangeEmpty:
        if (condition.end_key.empty() ||
            condition.key >= condition.end_key ||
            !condition.value.empty()) {
          return raftkv::Status::InvalidArgument(
              "范围为空条件无效");
        }
        break;
    }
  }
  return raftkv::Status::OK();
}

raftkv::proto::KvWriteConditionType ToProtoConditionType(
    KvConditionType type) {
  switch (type) {
    case KvConditionType::kKeyNotExists:
      return raftkv::proto::
          KV_WRITE_CONDITION_TYPE_KEY_NOT_EXISTS;
    case KvConditionType::kKeyEquals:
      return raftkv::proto::
          KV_WRITE_CONDITION_TYPE_KEY_EQUALS;
    case KvConditionType::kRangeEmpty:
      return raftkv::proto::
          KV_WRITE_CONDITION_TYPE_RANGE_EMPTY;
  }
  return raftkv::proto::
      KV_WRITE_CONDITION_TYPE_UNSPECIFIED;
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
        next_sequence_(1),
        write_gate_(loop) {
    if (loop_ == nullptr) {
      throw std::invalid_argument("KvBackendClient 的 EventLoop 不能为空");
    }
    if (region_cache_ == nullptr) {
      throw std::invalid_argument("KvBackendClient 的 RegionCache 不能为空");
    }
    ValidateOptions(options_);
  }

  Task<StatusOr<KvResponse>> ExecuteOnKey(
      std::string_view routing_key,
      std::string_view key,
      KvOperation operation,
      std::string_view value,
      bool linearizable) {
    if (routing_key.empty()) {
      co_return raftkv::Status::InvalidArgument(
          "KV 路由 Key 不能为空");
    }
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

    const std::string routing(routing_key);
    StatusOr<CachedRegion> located =
        co_await region_cache_->LocateKey(routing);
    if (!located.ok()) {
      co_return located.status();
    }
    CachedRegion route = std::move(located).value();
    const bool is_write = operation != KvOperation::kGet;
    if (is_write) {
      co_await write_gate_.Acquire();
    }
    WriteGateGuard write_guard(is_write ? &write_gate_ : nullptr);
    call.sequence = NextSequence();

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
        if (last_attempt) {
          co_return raftkv::Status::Timeout(
              "RaftKV Store 熔断中: " + address);
        }
        StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
            route.region_id, routing);
        if (!refreshed.ok()) {
          co_return refreshed.status();
        }
        route = std::move(refreshed).value();
        leader_override.clear();
        co_await AsyncSleep(loop_, backoff_ms);
        backoff_ms = NextBackoff(backoff_ms);
        continue;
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
          case raftkv::Code::kNotLeader:
          case raftkv::Code::kTimeout:
          case raftkv::Code::kIOError: {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, routing);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
            break;
          }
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
            KvResponse failure;
            failure.status = response.status;
            failure.message = response.message;
            co_return BusinessFailure(failure);
          }

          if (!response.leader_hint.empty() &&
              ParseEndpoint(response.leader_hint).has_value()) {
            leader_override = response.leader_hint;
          } else {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, routing);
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

  Task<StatusOr<KvResponse>> ExecuteBatchWrite(
      std::vector<KvWriteEntry> writes) {
    if (writes.empty() ||
        writes.size() > kMaxKvBatchWriteEntries) {
      co_return raftkv::Status::InvalidArgument(
          "RaftKV BatchWrite 数量必须在 1 到 1024 之间");
    }

    std::unordered_set<std::string> keys;
    for (const KvWriteEntry& write : writes) {
      if (write.operation != KvOperation::kPut &&
          write.operation != KvOperation::kDelete) {
        co_return raftkv::Status::InvalidArgument(
            "BatchWrite 只允许 Put 或 Delete");
      }
      if (write.key.empty()) {
        co_return raftkv::Status::InvalidArgument(
            "BatchWrite Key 不能为空");
      }
      if (write.operation == KvOperation::kDelete &&
          !write.value.empty()) {
        co_return raftkv::Status::InvalidArgument(
            "BatchWrite Delete 不能携带 value");
      }
      if (!keys.insert(write.key).second) {
        co_return raftkv::Status::InvalidArgument(
            "BatchWrite 不允许重复 Key");
      }
    }

    const std::string routing_key = writes.front().key;
    StatusOr<CachedRegion> located =
        co_await region_cache_->LocateKey(routing_key);
    if (!located.ok()) {
      co_return located.status();
    }
    CachedRegion route = std::move(located).value();
    for (const KvWriteEntry& write : writes) {
      if (!KeyInRegion(write.key, route)) {
        co_return raftkv::Status::InvalidArgument(
            "BatchWrite 的 Key 必须属于同一 Region");
      }
    }

    co_await write_gate_.Acquire();
    WriteGateGuard write_guard(&write_gate_);
    const uint64_t client_id = client_id_;
    const uint64_t sequence = NextSequence();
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
        if (last_attempt) {
          co_return raftkv::Status::Timeout(
              "RaftKV Store 熔断中: " + address);
        }
        StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
            route.region_id, routing_key);
        if (!refreshed.ok()) {
          co_return refreshed.status();
        }
        route = std::move(refreshed).value();
        for (const KvWriteEntry& write : writes) {
          if (!KeyInRegion(write.key, route)) {
            co_return raftkv::Status::InvalidArgument(
                "路由刷新后 BatchWrite Key 跨 Region");
          }
        }
        leader_override.clear();
        co_await AsyncSleep(loop_, backoff_ms);
        backoff_ms = NextBackoff(backoff_ms);
        continue;
      }

      StatusOr<KvResponse> response_result =
          co_await CallBatchStore(
              store->client.get(), client_id, sequence, writes, {});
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
          case raftkv::Code::kNotLeader:
          case raftkv::Code::kTimeout:
          case raftkv::Code::kIOError: {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, routing_key);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            for (const KvWriteEntry& write : writes) {
              if (!KeyInRegion(write.key, route)) {
                co_return raftkv::Status::InvalidArgument(
                    "路由刷新后 BatchWrite Key 跨 Region");
              }
            }
            leader_override.clear();
            break;
          }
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
                route.region_id, routing_key);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            for (const KvWriteEntry& write : writes) {
              if (!KeyInRegion(write.key, route)) {
                co_return raftkv::Status::InvalidArgument(
                    "路由刷新后 BatchWrite Key 跨 Region");
              }
            }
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

        case KvResponseStatus::kNotFound:
        case KvResponseStatus::kInvalidArgument:
        case KvResponseStatus::kInternal:
          store->breaker.RecordSuccess();
          co_return BusinessFailure(response);
      }

      co_await AsyncSleep(loop_, backoff_ms);
      backoff_ms = NextBackoff(backoff_ms);
    }

    co_return raftkv::Status::Timeout(
        "RaftKV BatchWrite 重试次数已耗尽");
  }

  Task<StatusOr<KvResponse>> ExecuteCheckAndBatchWrite(
      std::string_view routing_key,
      std::vector<KvWriteEntry> writes,
      std::vector<KvCondition> conditions) {
    if (routing_key.empty()) {
      co_return raftkv::Status::InvalidArgument(
          "条件批量写路由 Key 不能为空");
    }
    raftkv::Status validation = ValidateBatchWrites(writes);
    if (validation.ok()) {
      validation = ValidateConditions(conditions);
    }
    if (!validation.ok()) {
      co_return validation;
    }

    const std::string routing(routing_key);
    StatusOr<CachedRegion> located =
        co_await region_cache_->LocateKey(routing);
    if (!located.ok()) {
      co_return located.status();
    }
    CachedRegion route = std::move(located).value();
    co_await write_gate_.Acquire();
    WriteGateGuard write_guard(&write_gate_);
    const uint64_t client_id = client_id_;
    const uint64_t sequence = NextSequence();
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
        if (last_attempt) {
          co_return raftkv::Status::Timeout(
              "RaftKV Store 熔断中: " + address);
        }
        StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
            route.region_id, routing);
        if (!refreshed.ok()) {
          co_return refreshed.status();
        }
        route = std::move(refreshed).value();
        leader_override.clear();
        co_await AsyncSleep(loop_, backoff_ms);
        backoff_ms = NextBackoff(backoff_ms);
        continue;
      }

      StatusOr<KvResponse> response_result =
          co_await CallBatchStore(
              store->client.get(), client_id, sequence,
              writes, conditions);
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
          case raftkv::Code::kNotLeader:
          case raftkv::Code::kTimeout:
          case raftkv::Code::kIOError: {
            StatusOr<CachedRegion> refreshed =
                co_await RefreshRoute(route.region_id, routing);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
            break;
          }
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
          store->breaker.RecordSuccess();
          co_return response;

        case KvResponseStatus::kNotLeader:
          store->breaker.RecordSuccess();
          if (last_attempt) {
            co_return BusinessFailure(response);
          }
          if (!response.leader_hint.empty() &&
              ParseEndpoint(response.leader_hint).has_value()) {
            leader_override = response.leader_hint;
          } else {
            StatusOr<CachedRegion> refreshed =
                co_await RefreshRoute(route.region_id, routing);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
          }
          break;

        case KvResponseStatus::kTimeout:
          store->breaker.RecordFailure();
          if (last_attempt) {
            co_return BusinessFailure(response);
          }
          break;

        case KvResponseStatus::kNotFound:
        case KvResponseStatus::kInvalidArgument:
        case KvResponseStatus::kInternal:
          store->breaker.RecordSuccess();
          co_return BusinessFailure(response);
      }

      co_await AsyncSleep(loop_, backoff_ms);
      backoff_ms = NextBackoff(backoff_ms);
    }

    co_return raftkv::Status::Timeout(
        "RaftKV 条件 BatchWrite 重试次数已耗尽");
  }

  Task<StatusOr<KvScanResult>> ExecuteScan(
      std::string_view routing_key,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) {
    if (limit == 0 || limit > kMaxKvScanLimit) {
      co_return raftkv::Status::InvalidArgument(
          "RaftKV Scan limit 必须在 1 到 10000 之间");
    }
    if (!end_key.empty() && start_key >= end_key) {
      co_return raftkv::Status::InvalidArgument(
          "RaftKV Scan 范围为空或反向");
    }

    const std::string routing(routing_key);
    const std::string scan_start(start_key);
    const std::string scan_end(end_key);
    StatusOr<CachedRegion> located =
        co_await region_cache_->LocateKey(routing);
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
        if (last_attempt) {
          co_return raftkv::Status::Timeout(
              "RaftKV Store 熔断中: " + address);
        }
        StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
            route.region_id, routing);
        if (!refreshed.ok()) {
          co_return refreshed.status();
        }
        route = std::move(refreshed).value();
        leader_override.clear();
        co_await AsyncSleep(loop_, backoff_ms);
        backoff_ms = NextBackoff(backoff_ms);
        continue;
      }

      std::string effective_end;
      if (route.end_key.empty()) {
        effective_end = scan_end;
      } else if (scan_end.empty() || route.end_key < scan_end) {
        effective_end = route.end_key;
      } else {
        effective_end = scan_end;
      }

      StatusOr<KvScanResult> response_result = co_await CallScanStore(
          store->client.get(), scan_start, effective_end, limit);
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
          case raftkv::Code::kNotLeader:
          case raftkv::Code::kTimeout:
          case raftkv::Code::kIOError: {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, routing);
            if (!refreshed.ok()) {
              co_return refreshed.status();
            }
            route = std::move(refreshed).value();
            leader_override.clear();
            break;
          }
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

      KvScanResult response = std::move(response_result).value();
      switch (response.status) {
        case KvResponseStatus::kOk: {
          store->breaker.RecordSuccess();
          bool has_previous = false;
          std::string_view previous;
          for (const KvEntry& entry : response.entries) {
            if (entry.key < scan_start ||
                (has_previous && entry.key <= previous) ||
                (!effective_end.empty() &&
                 entry.key >= effective_end)) {
              co_return raftkv::Status::Corruption(
                  "RaftKV Scan 返回了无效 Key 顺序");
            }
            previous = entry.key;
            has_previous = true;
          }

          if (response.has_more) {
            if (response.entries.empty()) {
              co_return raftkv::Status::Corruption(
                  "RaftKV Scan has_more 缺少条目");
            }
            response.next_key =
                NextKeyAfter(response.entries.back().key);
          } else if (!effective_end.empty()) {
            response.next_key = effective_end;
          }

          if (response.next_key.has_value() &&
              !scan_end.empty() && *response.next_key >= scan_end) {
            response.next_key.reset();
          }
          co_return response;
        }

        case KvResponseStatus::kNotLeader: {
          store->breaker.RecordSuccess();
          if (last_attempt) {
            KvResponse failure;
            failure.status = response.status;
            failure.message = response.message;
            co_return BusinessFailure(failure);
          }

          if (!response.leader_hint.empty() &&
              ParseEndpoint(response.leader_hint).has_value()) {
            leader_override = response.leader_hint;
          } else {
            StatusOr<CachedRegion> refreshed = co_await RefreshRoute(
                route.region_id, routing);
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
            KvResponse failure;
            failure.status = response.status;
            failure.message = response.message;
            co_return BusinessFailure(failure);
          }
          break;

        case KvResponseStatus::kNotFound:
        case KvResponseStatus::kInvalidArgument:
        case KvResponseStatus::kInternal: {
          store->breaker.RecordSuccess();
          KvResponse failure;
          failure.status = response.status;
          failure.message = response.message;
          co_return BusinessFailure(failure);
        }
      }

      co_await AsyncSleep(loop_, backoff_ms);
      backoff_ms = NextBackoff(backoff_ms);
    }

    co_return raftkv::Status::Timeout("RaftKV Scan 重试次数已耗尽");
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

  Task<StatusOr<KvResponse>> CallBatchStore(
      raftkv::RpcClient* client,
      uint64_t client_id,
      uint64_t sequence,
      const std::vector<KvWriteEntry>& writes,
      const std::vector<KvCondition>& conditions) {
    if (!co_await WaitUntilConnected(client)) {
      co_return raftkv::Status::Timeout(
          "RaftKV Store 连接超时");
    }

    raftkv::proto::KvBatchWriteRequest request;
    request.set_client_id(client_id);
    request.set_seq_num(sequence);
    for (const KvWriteEntry& write : writes) {
      raftkv::proto::KvWrite* proto_write =
          request.add_writes();
      proto_write->set_type(
          write.operation == KvOperation::kPut
              ? raftkv::proto::KV_COMMAND_TYPE_PUT
              : raftkv::proto::KV_COMMAND_TYPE_DELETE);
      proto_write->set_key(write.key);
      proto_write->set_value(write.value);
    }
    for (const KvCondition& condition : conditions) {
      raftkv::proto::KvWriteCondition* proto_condition =
          request.add_conditions();
      proto_condition->set_type(
          ToProtoConditionType(condition.type));
      proto_condition->set_key(condition.key);
      proto_condition->set_end_key(condition.end_key);
      proto_condition->set_value(condition.value);
    }
    StatusOr<raftkv::proto::KvBatchWriteResponse> response =
        co_await CoCall<raftkv::proto::KvBatchWriteResponse>(
            client, raftkv::kKvBatchWriteRpcMethod, request,
            options_.rpc_timeout_ms);
    if (!response.ok()) {
      co_return response.status();
    }
    co_return ToKvResponse(response.value());
  }

  Task<StatusOr<KvScanResult>> CallScanStore(
      raftkv::RpcClient* client,
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit) {
    if (!co_await WaitUntilConnected(client)) {
      co_return raftkv::Status::Timeout(
          "RaftKV Store 连接超时");
    }

    raftkv::proto::KvScanRequest request;
    request.set_start_key(start_key.data(), start_key.size());
    request.set_end_key(end_key.data(), end_key.size());
    request.set_limit(static_cast<uint32_t>(limit));
    StatusOr<raftkv::proto::KvScanResponse> response =
        co_await CoCall<raftkv::proto::KvScanResponse>(
            client, raftkv::kKvScanRpcMethod, request,
            options_.rpc_timeout_ms);
    if (!response.ok()) {
      co_return response.status();
    }

    KvScanResult result;
    result.status = ToKvResponseStatus(response.value().status());
    result.has_more = response.value().has_more();
    result.message = response.value().message();
    result.leader_hint = response.value().leader_hint();
    result.entries.reserve(
        static_cast<std::size_t>(response.value().entries_size()));
    for (const raftkv::proto::KvEntry& entry :
         response.value().entries()) {
      result.entries.push_back(
          KvEntry{entry.key(), entry.value()});
    }
    co_return result;
  }

  raftkv::EventLoop* loop_;
  RegionCache* region_cache_;
  KvBackendClientOptions options_;
  uint64_t client_id_;
  std::atomic<uint64_t> next_sequence_;
  WriteGate write_gate_;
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
  co_return co_await ExecuteOnKey(
      key, key, operation, value, linearizable);
}

Task<StatusOr<KvResponse>> KvBackendClient::ExecuteOnKey(
    std::string_view routing_key,
    std::string_view key,
    KvOperation operation,
    std::string_view value,
    bool linearizable) {
  co_return co_await impl_->ExecuteOnKey(
      routing_key, key, operation, value, linearizable);
}

Task<StatusOr<KvResponse>> KvBackendClient::ExecuteBatchWrite(
    std::vector<KvWriteEntry> writes) {
  co_return co_await impl_->ExecuteBatchWrite(
      std::move(writes));
}

Task<StatusOr<KvResponse>>
KvBackendClient::ExecuteCheckAndBatchWrite(
    std::string_view routing_key,
    std::vector<KvWriteEntry> writes,
    std::vector<KvCondition> conditions) {
  co_return co_await impl_->ExecuteCheckAndBatchWrite(
      routing_key, std::move(writes), std::move(conditions));
}

Task<StatusOr<KvScanResult>> KvBackendClient::ExecuteScan(
    std::string_view start_key,
    std::string_view end_key,
    std::size_t limit) {
  co_return co_await ExecuteScan(
      start_key, start_key, end_key, limit);
}

Task<StatusOr<KvScanResult>> KvBackendClient::ExecuteScan(
    std::string_view routing_key,
    std::string_view start_key,
    std::string_view end_key,
    std::size_t limit) {
  co_return co_await impl_->ExecuteScan(
      routing_key, start_key, end_key, limit);
}

}  // namespace raftproxy
