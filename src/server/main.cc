#include <charconv>
#include <cmath>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <pthread.h>
#include <string>
#include <string_view>
#include <stdexcept>
#include <system_error>
#include <thread>

#include "raftkv/net/event_loop.h"
#include "raftproxy/route/pd_client.h"
#include "raftproxy/route/region_cache.h"
#include "raftproxy/server/client_session.h"
#include "raftproxy/server/command_dispatcher.h"
#include "raftproxy/server/proxy_server.h"
#include "raftproxy/server/rate_limiter.h"
#include "raftproxy/server/session_handler.h"
#include "raftproxy/storage_client/kv_backend_client.h"
#include "raftproxy/txn/lock_resolver.h"
#include "raftproxy/txn/txn_coordinator.h"

namespace {

struct CommandLineOptions {
  std::string pd_endpoint = "127.0.0.1:2379";
  std::string listen_ip = "0.0.0.0";
  std::uint16_t port = 6379;
  std::size_t rate_capacity = 100000;
  double rate_refill = 100000.0;
  std::uint64_t lock_ttl_ms = 3000;
};

class TsoTimestampOracle final : public raftproxy::TxnTimestampOracle {
 public:
  explicit TsoTimestampOracle(raftproxy::TsoClient* client)
      : client_(client) {
    if (client_ == nullptr) {
      throw std::invalid_argument("TSO 客户端不能为空");
    }
  }

  raftproxy::Task<raftproxy::StatusOr<std::uint64_t>>
  GetTimestamp() override {
    co_return co_await client_->GetTimestamp();
  }

 private:
  raftproxy::TsoClient* client_;
};

bool StartsWith(std::string_view value, std::string_view prefix) {
  return value.starts_with(prefix);
}

void PrintUsage(const char* program) {
  std::cerr
      << "usage: " << program
      << " [--pd=HOST:PORT] [--listen-ip=IP] [--port=PORT]"
      << " [--rate-capacity=N] [--rate-refill=N]"
      << " [--lock-ttl-ms=N]\n";
}

template <typename Integer>
bool ParseInteger(std::string_view text, Integer* output) {
  if (output == nullptr || text.empty()) {
    return false;
  }
  Integer value{};
  const auto [end, error] = std::from_chars(
      text.data(), text.data() + text.size(), value);
  if (error != std::errc{} ||
      end != text.data() + text.size()) {
    return false;
  }
  *output = value;
  return true;
}

bool ParseOptions(
    int argc, char** argv, CommandLineOptions* options) {
  for (int index = 1; index < argc; ++index) {
    const std::string_view argument(argv[index]);
    if (StartsWith(argument, "--pd=")) {
      options->pd_endpoint = std::string(argument.substr(5));
      continue;
    }
    if (StartsWith(argument, "--listen-ip=")) {
      options->listen_ip = std::string(argument.substr(12));
      continue;
    }
    if (StartsWith(argument, "--port=")) {
      std::uint32_t port = 0;
      if (!ParseInteger(argument.substr(7), &port) ||
          port == 0 || port > 65535) {
        std::cerr << "invalid --port\n";
        return false;
      }
      options->port = static_cast<std::uint16_t>(port);
      continue;
    }
    if (StartsWith(argument, "--rate-capacity=")) {
      if (!ParseInteger(
              argument.substr(16), &options->rate_capacity) ||
          options->rate_capacity == 0) {
        std::cerr << "invalid --rate-capacity\n";
        return false;
      }
      continue;
    }
    if (StartsWith(argument, "--rate-refill=")) {
      const std::string value(argument.substr(14));
      std::size_t consumed = 0;
      try {
        options->rate_refill = std::stod(value, &consumed);
      } catch (...) {
        consumed = 0;
      }
      if (consumed != value.size() ||
          !std::isfinite(options->rate_refill) ||
          options->rate_refill < 0.0) {
        std::cerr << "invalid --rate-refill\n";
        return false;
      }
      continue;
    }
    if (StartsWith(argument, "--lock-ttl-ms=")) {
      if (!ParseInteger(
              argument.substr(14), &options->lock_ttl_ms) ||
          options->lock_ttl_ms == 0) {
        std::cerr << "invalid --lock-ttl-ms\n";
        return false;
      }
      continue;
    }

    std::cerr << "unknown option: " << argument << '\n';
    return false;
  }

  if (options->pd_endpoint.empty() || options->listen_ip.empty()) {
    return false;
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  CommandLineOptions command_line;
  for (int index = 1; index < argc; ++index) {
    if (std::string_view(argv[index]) == "--help") {
      PrintUsage(argv[0]);
      return 0;
    }
  }
  if (!ParseOptions(argc, argv, &command_line)) {
    PrintUsage(argv[0]);
    return 1;
  }

  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) {
    std::cerr << "failed to block termination signals\n";
    return 1;
  }

  raftkv::EventLoop loop;
  raftproxy::PdClientOptions pd_options;
  pd_options.endpoint = command_line.pd_endpoint;
  raftproxy::PdClient pd_client(&loop, pd_options);
  raftproxy::TsoClient tso_client(&loop, std::move(pd_options));
  raftproxy::RegionCache region_cache(&loop, &pd_client);
  raftproxy::KvBackendClientOptions kv_options;
  // 覆盖一次 RaftKV 选主窗口；每次网络失败都会刷新 PD 路由。
  kv_options.max_attempts = 50;
  kv_options.initial_backoff_ms = 10;
  kv_options.max_backoff_ms = 250;
  raftproxy::KvBackendClient kv_client(
      &loop, &region_cache, kv_options);
  raftproxy::CommandDispatcher dispatcher(&kv_client);
  raftproxy::KvTxnBackend txn_backend(&region_cache, &kv_client);
  raftproxy::LockResolver lock_resolver(&txn_backend);
  TsoTimestampOracle timestamp_oracle(&tso_client);
  raftproxy::TxnCoordinatorOptions coordinator_options;
  coordinator_options.lock_ttl_ms = command_line.lock_ttl_ms;
  raftproxy::TxnCoordinator coordinator(
      &timestamp_oracle, &txn_backend, &lock_resolver,
      coordinator_options);
  raftproxy::TokenBucketRateLimiter rate_limiter(
      command_line.rate_capacity, command_line.rate_refill);

  raftproxy::ProxyServerOptions server_options;
  server_options.listen_ip = command_line.listen_ip;
  server_options.port = command_line.port;
  raftproxy::ProxyServer server(
      &loop, std::move(server_options),
      [&]() -> std::unique_ptr<raftproxy::SessionHandler> {
        return std::make_unique<raftproxy::ClientSession>(
            &dispatcher, &timestamp_oracle, &txn_backend,
            &lock_resolver, &coordinator);
      },
      &rate_limiter);

  const raftkv::Status start_status = server.Start();
  if (!start_status.ok()) {
    std::cerr << start_status.ToString() << '\n';
    return 1;
  }

  std::jthread signal_thread([&server, signals] {
    int signal = 0;
    (void)sigwait(&signals, &signal);
    server.RequestStop();
  });

  std::cout << "raftproxy listening on " << command_line.listen_ip
            << ":" << server.Port() << '\n';
  loop.Loop();

  server.RequestStop();
  signal_thread.join();
  pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
  return 0;
}
