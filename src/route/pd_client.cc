#include "raftproxy/route/pd_client.h"

#include <charconv>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>

#include "pd.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"
#include "raftproxy/coro/executor.h"
#include "raftproxy/storage_client/rpc_awaiter.h"

namespace raftproxy {
namespace {

constexpr uint64_t kTsoLogicalBits = 18;
constexpr uint64_t kTsoLogicalSpace = 1ULL << kTsoLogicalBits;
constexpr uint64_t kTsoMaxPhysical = (1ULL << 46) - 1;

struct Endpoint {
  std::string host;
  uint16_t port = 0;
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

raftkv::Status ParsePdError(std::string_view error) {
  const std::size_t separator = error.find(':');
  const std::string_view code = error.substr(0, separator);
  if (code == "NotFound") {
    return raftkv::Status::NotFound(std::string(error));
  }
  if (code == "NotLeader") {
    return raftkv::Status::NotLeader(std::string(error));
  }
  if (code == "Timeout") {
    return raftkv::Status::Timeout(std::string(error));
  }
  if (code == "InvalidArgument") {
    return raftkv::Status::InvalidArgument(std::string(error));
  }
  if (code == "Corruption") {
    return raftkv::Status::Corruption(std::string(error));
  }
  if (code == "IOError") {
    return raftkv::Status::IOError(std::string(error));
  }
  return raftkv::Status::IOError(std::string(error));
}

// 在 EventLoop 线程复用各 PD endpoint 的长连接。
class PdRpcChannel {
 public:
  PdRpcChannel(raftkv::EventLoop* loop,
               uint64_t timeout_ms,
               uint64_t retry_interval_ms,
               uint32_t max_attempts)
      : loop_(loop),
        timeout_ms_(timeout_ms),
        retry_interval_ms_(retry_interval_ms),
        max_attempts_(max_attempts) {}

  raftkv::Status SwitchEndpoint(std::string_view endpoint) {
    const std::optional<Endpoint> parsed = ParseEndpoint(endpoint);
    if (!parsed.has_value()) {
      return raftkv::Status::InvalidArgument(
          "PD endpoint 格式无效");
    }

    const std::string key(endpoint);
    auto iterator = clients_.find(key);
    if (iterator == clients_.end()) {
      auto client = std::make_unique<raftkv::RpcClient>(
          loop_, "raftproxy-pd-" + key, parsed->host, parsed->port);
      client->Connect();
      iterator = clients_.emplace(key, std::move(client)).first;
    }
    current_ = iterator->second.get();
    return raftkv::Status::OK();
  }

  bool Connected() const {
    return current_ != nullptr && current_->Connected();
  }

  raftkv::RpcClient* client() const { return current_; }
  raftkv::EventLoop* loop() const { return loop_; }
  uint64_t timeout_ms() const { return timeout_ms_; }
  uint64_t retry_interval_ms() const { return retry_interval_ms_; }
  uint32_t max_attempts() const { return max_attempts_; }

 private:
  raftkv::EventLoop* loop_;
  uint64_t timeout_ms_;
  uint64_t retry_interval_ms_;
  uint32_t max_attempts_;
  std::unordered_map<std::string,
                     std::unique_ptr<raftkv::RpcClient>>
      clients_;
  raftkv::RpcClient* current_ = nullptr;
};

void ValidateOptions(const raftkv::EventLoop* loop,
                     const PdClientOptions& options) {
  if (loop == nullptr) {
    throw std::invalid_argument("PD EventLoop 不能为空");
  }
  if (options.endpoint.empty()) {
    throw std::invalid_argument("PD endpoint 不能为空");
  }
  if (options.rpc_timeout_ms == 0 ||
      options.retry_interval_ms == 0 ||
      options.max_attempts == 0) {
    throw std::invalid_argument("PD 重试配置必须为正数");
  }
}

}  // namespace

class PdClient::Impl {
 public:
  Impl(raftkv::EventLoop* loop, PdClientOptions options)
      : channel_(loop, options.rpc_timeout_ms,
                 options.retry_interval_ms,
                 options.max_attempts),
        max_redirects_(options.max_redirects) {
    ValidateOptions(loop, options);
    const raftkv::Status status =
        channel_.SwitchEndpoint(options.endpoint);
    if (!status.ok()) {
      throw std::invalid_argument(status.ToString());
    }
  }

  Task<StatusOr<RegionRoute>> GetRegionByKey(
      std::string_view key) {
    uint32_t redirects = 0;
    for (uint32_t attempt = 0; attempt < channel_.max_attempts();
         ++attempt) {
      if (!channel_.Connected()) {
        co_await AsyncSleep(channel_.loop(),
                            channel_.retry_interval_ms());
        continue;
      }

      raftpd::proto::GetRegionRequest request;
      request.set_key(key.data(), key.size());
      StatusOr<raftpd::proto::GetRegionResponse> result =
          co_await CoCall<raftpd::proto::GetRegionResponse>(
              channel_.client(), raftpd::kPdGetRegionRpcMethod,
              request, channel_.timeout_ms());
      if (!result.ok()) {
        co_return result.status();
      }

      // 控制面响应转为独立快照，避免嵌套 Region 跨异步返回链共享生命周期。
      raftpd::proto::GetRegionResponse response;
      response.CopyFrom(result.value());
      if (!response.error().empty()) {
        const raftkv::Status error = ParsePdError(response.error());
        if (error.code() != raftkv::Code::kNotLeader ||
            response.leader_hint().empty() ||
            redirects >= max_redirects_) {
          co_return error;
        }
        const raftkv::Status switch_status =
            channel_.SwitchEndpoint(response.leader_hint());
        if (!switch_status.ok()) {
          co_return switch_status;
        }
        ++redirects;
        continue;
      }

      if (!response.has_region() ||
          !response.has_leader() ||
          !response.has_leader_store() ||
          response.region().id() == 0 ||
          response.leader().id() == 0 ||
          response.leader().store_id() == 0 ||
          response.leader_store().id() == 0 ||
          response.leader_store().address().empty()) {
        co_return raftkv::Status::Corruption(
            "PD Region 响应字段不完整");
      }

      RegionRoute route;
      route.region_id = response.region().id();
      route.start_key = response.region().start_key();
      route.end_key = response.region().end_key();
      route.epoch_conf_ver = response.region().epoch().conf_ver();
      route.epoch_version = response.region().epoch().version();
      route.leader_peer_id = response.leader().id();
      route.leader_store_id = response.leader_store().id();
      route.leader_address = response.leader_store().address();
      co_return route;
    }
    co_return raftkv::Status::Timeout(
        "PD Region 查询连接或重试超限");
  }

 private:
  PdRpcChannel channel_;
  uint32_t max_redirects_;
};

class TsoClient::Impl {
 public:
  Impl(raftkv::EventLoop* loop, PdClientOptions options)
      : channel_(loop, options.rpc_timeout_ms,
                 options.retry_interval_ms,
                 options.max_attempts),
        max_redirects_(options.max_redirects) {
    ValidateOptions(loop, options);
    const raftkv::Status status =
        channel_.SwitchEndpoint(options.endpoint);
    if (!status.ok()) {
      throw std::invalid_argument(status.ToString());
    }
  }

  Task<StatusOr<uint64_t>> GetTimestamp() {
    uint32_t redirects = 0;
    for (uint32_t attempt = 0; attempt < channel_.max_attempts();
         ++attempt) {
      if (!channel_.Connected()) {
        co_await AsyncSleep(channel_.loop(),
                            channel_.retry_interval_ms());
        continue;
      }

      raftpd::proto::TsoRequest request;
      request.set_count(1);
      StatusOr<raftpd::proto::TsoResponse> result =
          co_await CoCall<raftpd::proto::TsoResponse>(
              channel_.client(), raftpd::kPdGetTsoRpcMethod,
              request, channel_.timeout_ms());
      if (!result.ok()) {
        co_return result.status();
      }

      const raftpd::proto::TsoResponse& response = result.value();
      if (!response.error().empty()) {
        const raftkv::Status error = ParsePdError(response.error());
        if (error.code() != raftkv::Code::kNotLeader ||
            response.leader_hint().empty() ||
            redirects >= max_redirects_) {
          co_return error;
        }
        const raftkv::Status switch_status =
            channel_.SwitchEndpoint(response.leader_hint());
        if (!switch_status.ok()) {
          co_return switch_status;
        }
        ++redirects;
        continue;
      }

      if (response.count() != 1 ||
          response.physical_ms() > kTsoMaxPhysical ||
          response.logical() >= kTsoLogicalSpace) {
        co_return raftkv::Status::Corruption(
            "PD TSO 响应字段无效");
      }
      const uint64_t timestamp =
          (response.physical_ms() << kTsoLogicalBits) |
          response.logical();
      co_return timestamp;
    }
    co_return raftkv::Status::Timeout(
        "PD TSO 请求连接或重试超限");
  }

 private:
  PdRpcChannel channel_;
  uint32_t max_redirects_;
};

PdClient::PdClient(raftkv::EventLoop* loop,
                   PdClientOptions options)
    : impl_(std::make_unique<Impl>(loop, std::move(options))) {}

PdClient::~PdClient() = default;

Task<StatusOr<RegionRoute>> PdClient::GetRegionByKey(
    std::string_view key) {
  co_return co_await impl_->GetRegionByKey(key);
}

TsoClient::TsoClient(raftkv::EventLoop* loop,
                     PdClientOptions options)
    : impl_(std::make_unique<Impl>(loop, std::move(options))) {}

TsoClient::~TsoClient() = default;

Task<StatusOr<uint64_t>> TsoClient::GetTimestamp() {
  co_return co_await impl_->GetTimestamp();
}

}  // namespace raftproxy
