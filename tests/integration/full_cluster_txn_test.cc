#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "raftkv/net/buffer.h"
#include "raftproxy/protocol/resp_parser.h"
#include "raftproxy/protocol/resp_value.h"

namespace {

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

struct Options {
  std::string host = "127.0.0.1";
  std::uint16_t port = 0;
  fs::path fault_ready;
  fs::path fault_done;
  std::size_t workers = 4;
  std::size_t post_fault_transactions = 4;
  std::chrono::seconds timeout{60};
};

std::string TypeName(raftproxy::RespType type) {
  switch (type) {
    case raftproxy::RespType::kSimpleString:
      return "simple-string";
    case raftproxy::RespType::kError:
      return "error";
    case raftproxy::RespType::kInteger:
      return "integer";
    case raftproxy::RespType::kBulkString:
      return "bulk-string";
    case raftproxy::RespType::kArray:
      return "array";
    case raftproxy::RespType::kNull:
      return "null";
  }
  return "unknown";
}

std::string Describe(const raftproxy::RespValue& value) {
  if (value.type == raftproxy::RespType::kSimpleString ||
      value.type == raftproxy::RespType::kError ||
      value.type == raftproxy::RespType::kBulkString) {
    return TypeName(value.type) + ": " + value.text;
  }
  if (value.type == raftproxy::RespType::kInteger) {
    return "integer: " + std::to_string(value.integer);
  }
  if (value.type == raftproxy::RespType::kArray) {
    std::string output =
        "array(" + std::to_string(value.elements.size()) + ")";
    for (const raftproxy::RespValue& element : value.elements) {
      output += " [" + Describe(element) + "]";
    }
    return output;
  }
  return "null";
}

bool IsSimpleOk(const raftproxy::RespValue& value) {
  return value.type == raftproxy::RespType::kSimpleString &&
         value.text == "OK";
}

class RespClient {
 public:
  RespClient(std::string host, std::uint16_t port)
      : host_(std::move(host)), port_(port) {
    Connect();
  }

  ~RespClient() { Disconnect(); }

  RespClient(const RespClient&) = delete;
  RespClient& operator=(const RespClient&) = delete;

  raftproxy::RespValue Call(
      std::initializer_list<std::string> arguments) {
    return Call(std::vector<std::string>(arguments));
  }

  raftproxy::RespValue Call(
      const std::vector<std::string>& arguments) {
    if (!connected_) {
      Connect();
    }
    std::string encoded = "*" + std::to_string(arguments.size()) + "\r\n";
    for (const std::string& argument : arguments) {
      encoded += "$" + std::to_string(argument.size()) + "\r\n";
      encoded += argument;
      encoded += "\r\n";
    }
    SendAll(encoded);
    return ReadValue();
  }

  void Reset() noexcept {
    Disconnect();
  }

 private:
  static constexpr std::size_t kMaxResponseBytes =
      16U * 1024U * 1024U;

  void Connect() {
    Disconnect();
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
      throw std::runtime_error("无法创建 RESP socket");
    }

    timeval timeout{};
    timeout.tv_sec = 10;
    ::setsockopt(
        fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    ::setsockopt(
        fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port_);
    if (::inet_pton(AF_INET, host_.c_str(), &address.sin_addr) != 1 ||
        ::connect(
            fd, reinterpret_cast<sockaddr*>(&address),
            sizeof(address)) != 0) {
      ::close(fd);
      throw std::runtime_error(
          "无法连接 RaftProxy " + host_ + ":" +
          std::to_string(port_));
    }
    fd_ = fd;
    connected_ = true;
  }

  void Disconnect() noexcept {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
    connected_ = false;
    input_ = raftkv::Buffer();
  }

  void SendAll(std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
      const ssize_t count = ::send(
          fd_, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
      if (count <= 0) {
        throw std::runtime_error("RESP 请求发送失败");
      }
      sent += static_cast<std::size_t>(count);
    }
  }

  raftproxy::RespValue ReadValue() {
    std::size_t received = 0;
    while (received < kMaxResponseBytes) {
      raftproxy::RespValue value;
      const raftproxy::ParseResult result =
          raftproxy::TryParse(&input_, &value);
      if (result == raftproxy::ParseResult::kOk) {
        return value;
      }
      if (result == raftproxy::ParseResult::kProtocolError) {
        throw std::runtime_error("RaftProxy 返回了无效 RESP");
      }

      char buffer[16 * 1024];
      const ssize_t count = ::recv(fd_, buffer, sizeof(buffer), 0);
      if (count <= 0) {
        throw std::runtime_error("RESP 响应读取失败");
      }
      input_.Append(buffer, static_cast<std::size_t>(count));
      received += static_cast<std::size_t>(count);
    }
    throw std::runtime_error("RESP 响应超过大小限制");
  }

  std::string host_;
  std::uint16_t port_;
  int fd_ = -1;
  bool connected_ = false;
  raftkv::Buffer input_;
};

void RequireSimpleOk(
    const raftproxy::RespValue& response, std::string_view operation) {
  if (!IsSimpleOk(response)) {
    throw std::runtime_error(
        std::string(operation) + " 失败: " + Describe(response));
  }
}

void RequireQueued(
    const raftproxy::RespValue& response, std::string_view operation) {
  if (response.type != raftproxy::RespType::kSimpleString ||
      response.text != "QUEUED") {
    throw std::runtime_error(
        std::string(operation) + " 未排队: " + Describe(response));
  }
}

void RequireValue(
    const raftproxy::RespValue& response,
    std::string_view expected,
    std::string_view operation) {
  if (response.type != raftproxy::RespType::kBulkString ||
      response.text != expected) {
    throw std::runtime_error(
        std::string(operation) + " 值错误: " + Describe(response));
  }
}

void WriteMarker(const fs::path& path) {
  std::ofstream marker(path, std::ios::binary | std::ios::trunc);
  if (!marker) {
    throw std::runtime_error("无法创建故障同步文件: " + path.string());
  }
}

bool WaitForMarker(
    const fs::path& path, Clock::time_point deadline) {
  while (Clock::now() < deadline) {
    if (fs::exists(path)) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return false;
}

void WaitForConnection(
    RespClient* client, Clock::time_point deadline) {
  std::string last_error = "proxy is not ready";
  while (Clock::now() < deadline) {
    try {
      raftproxy::RespValue response =
          client->Call({"GET", "raftproxy:integration:ready"});
      if (response.type != raftproxy::RespType::kError) {
        return;
      }
      last_error = Describe(response);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } catch (const std::exception& error) {
      last_error = error.what();
      client->Reset();
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  throw std::runtime_error("等待 RaftProxy 就绪失败: " + last_error);
}

template <typename Operation>
void RetryUntilSuccess(
    RespClient* client, Clock::time_point deadline,
    std::string_view description, Operation operation) {
  std::string last_error = "not attempted";
  while (Clock::now() < deadline) {
    try {
      operation();
      return;
    } catch (const std::exception& error) {
      last_error = error.what();
      client->Reset();
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  throw std::runtime_error(
      std::string(description) + " 重试超时: " + last_error);
}

void RunMixedBaseline(
    RespClient* client, const std::string& prefix) {
  const std::string first = prefix + ":plain:a";
  const std::string second = prefix + ":plain:b";
  RequireSimpleOk(
      client->Call({"SET", first, "one"}), "SET first");
  RequireSimpleOk(
      client->Call({"SET", second, "two"}), "SET second");
  RequireValue(client->Call({"GET", first}), "one", "GET first");

  raftproxy::RespValue mget =
      client->Call({"MGET", first, second, prefix + ":plain:missing"});
  if (mget.type != raftproxy::RespType::kArray ||
      mget.elements.size() != 3 ||
      mget.elements[0].text != "one" ||
      mget.elements[1].text != "two" ||
      mget.elements[2].type != raftproxy::RespType::kNull) {
    throw std::runtime_error("MGET 基线失败: " + Describe(mget));
  }

  RequireSimpleOk(
      client->Call({"MSET", first, "three", second, "four"}),
      "MSET");
  RequireValue(client->Call({"GET", first}), "three", "GET after MSET");
  RequireValue(client->Call({"GET", second}), "four", "GET after MSET");

  raftproxy::RespValue deleted = client->Call({"DEL", second});
  if (deleted.type != raftproxy::RespType::kInteger ||
      deleted.integer != 1) {
    throw std::runtime_error("DEL 基线失败: " + Describe(deleted));
  }
  if (client->Call({"GET", second}).type !=
      raftproxy::RespType::kNull) {
    throw std::runtime_error("DEL 后 Key 仍存在");
  }
}

struct Pair {
  std::string first;
  std::string second;
  std::string value;
};

bool ReadTransactionPair(
    RespClient* client, const Pair& pair) {
  try {
    RequireSimpleOk(client->Call({"BEGIN"}), "reader BEGIN");
    RequireQueued(
        client->Call({"GET", pair.first}), "queued reader GET first");
    RequireQueued(
        client->Call({"GET", pair.second}), "queued reader GET second");
    raftproxy::RespValue executed = client->Call({"COMMIT"});
    return executed.type == raftproxy::RespType::kArray &&
           executed.elements.size() == 2 &&
           executed.elements[0].type ==
               raftproxy::RespType::kBulkString &&
           executed.elements[0].text == pair.value &&
           executed.elements[1].type ==
               raftproxy::RespType::kBulkString &&
           executed.elements[1].text == pair.value;
  } catch (...) {
    client->Reset();
    return false;
  }
}

void RunBaselineTransaction(
    RespClient* client, const std::string& prefix) {
  const std::string first = prefix + ":txn:baseline:a";
  const std::string second = prefix + ":txn:baseline:b";
  const std::string value = prefix + ":baseline-value";

  RequireSimpleOk(client->Call({"BEGIN"}), "BEGIN");
  RequireQueued(client->Call({"SET", first, value}), "queued SET first");
  RequireQueued(
      client->Call({"SET", second, value}), "queued SET second");
  RequireQueued(client->Call({"GET", first}), "queued GET");

  raftproxy::RespValue executed = client->Call({"COMMIT"});
  if (executed.type != raftproxy::RespType::kArray ||
      executed.elements.size() != 3 ||
      !IsSimpleOk(executed.elements[0]) ||
      !IsSimpleOk(executed.elements[1]) ||
      executed.elements[2].type != raftproxy::RespType::kBulkString ||
      executed.elements[2].text != value) {
    throw std::runtime_error(
        "COMMIT 基线失败: " + Describe(executed));
  }
  const Pair committed{first, second, value};
  for (std::size_t attempt = 0; attempt < 20; ++attempt) {
    if (ReadTransactionPair(client, committed)) {
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  throw std::runtime_error("事务提交后的新快照未读到两个新值");
}

struct WorkloadState {
  std::atomic<bool> failed{false};
  std::atomic<bool> started{false};
  std::mutex error_mutex;
  std::string first_error;
  std::vector<std::vector<Pair>> committed;
  std::vector<std::size_t> post_fault_counts;
};

void RecordFailure(WorkloadState* state, std::string message) {
  if (state->failed.exchange(true)) {
    return;
  }
  std::lock_guard<std::mutex> lock(state->error_mutex);
  state->first_error = std::move(message);
}

std::string WorkerError(
    std::size_t worker, std::size_t round, std::string_view detail) {
  return "worker=" + std::to_string(worker) +
         " round=" + std::to_string(round) + ": " +
         std::string(detail);
}

void CommitConsistentPair(
    RespClient* client, const Pair& pair, std::string_view context) {
  std::string last_failure = "no attempt completed";
  for (std::size_t attempt = 0; attempt < 80; ++attempt) {
    try {
      raftproxy::RespValue response = client->Call({"BEGIN"});
      if (!IsSimpleOk(response)) {
        last_failure = "BEGIN: " + Describe(response);
        std::this_thread::sleep_for(
            std::chrono::milliseconds(100));
        continue;
      }
      response = client->Call({"SET", pair.first, pair.value});
      if (response.type != raftproxy::RespType::kSimpleString ||
          response.text != "QUEUED") {
        last_failure = "SET first: " + Describe(response);
        client->Reset();
        std::this_thread::sleep_for(
            std::chrono::milliseconds(100));
        continue;
      }
      response = client->Call({"SET", pair.second, pair.value});
      if (response.type != raftproxy::RespType::kSimpleString ||
          response.text != "QUEUED") {
        last_failure = "SET second: " + Describe(response);
        client->Reset();
        std::this_thread::sleep_for(
            std::chrono::milliseconds(100));
        continue;
      }
      raftproxy::RespValue executed = client->Call({"COMMIT"});
      if (executed.type == raftproxy::RespType::kArray &&
          executed.elements.size() == 2 &&
          IsSimpleOk(executed.elements[0]) &&
          IsSimpleOk(executed.elements[1])) {
        for (std::size_t verify = 0; verify < 20; ++verify) {
          if (ReadTransactionPair(client, pair)) {
            return;
          }
          std::this_thread::sleep_for(
              std::chrono::milliseconds(50));
        }
        last_failure = "readback did not observe both values";
      } else {
        last_failure = "COMMIT: " + Describe(executed);
      }
    } catch (const std::exception& error) {
      last_failure = error.what();
      client->Reset();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  throw std::runtime_error(
      std::string(context) + " 重试耗尽: " + last_failure);
}

void RunWorker(
    std::size_t worker,
    const Options& options,
    const std::string& prefix,
    WorkloadState* state) {
  try {
    RespClient client(options.host, options.port);
    state->started.store(true, std::memory_order_release);
    const Clock::time_point deadline =
        Clock::now() + options.timeout;
    std::size_t round = 0;

    while (!fs::exists(options.fault_done)) {
      if (Clock::now() >= deadline) {
        throw std::runtime_error("等待故障完成标记超时");
      }
      Pair pair{
          prefix + ":txn:" + std::to_string(worker) + ":" +
              std::to_string(round) + ":a",
          prefix + ":txn:" + std::to_string(worker) + ":" +
              std::to_string(round) + ":b",
          "value-" + std::to_string(worker) + "-" +
              std::to_string(round)};
      CommitConsistentPair(&client, pair, "故障前事务");
      state->committed[worker].push_back(pair);
      ++round;
    }

    for (std::size_t index = 0;
         index < options.post_fault_transactions; ++index) {
      Pair pair{
          prefix + ":txn:" + std::to_string(worker) + ":post:" +
              std::to_string(index) + ":a",
          prefix + ":txn:" + std::to_string(worker) + ":post:" +
              std::to_string(index) + ":b",
          "post-value-" + std::to_string(worker) + "-" +
              std::to_string(index)};
      CommitConsistentPair(&client, pair, "故障后事务");
      state->committed[worker].push_back(pair);
      ++state->post_fault_counts[worker];
    }
  } catch (const std::exception& error) {
    RecordFailure(state, WorkerError(worker, 0, error.what()));
  } catch (...) {
    RecordFailure(state, WorkerError(worker, 0, "未知异常"));
  }
}

void VerifyCommittedPairs(
    RespClient* client, const WorkloadState& state) {
  std::size_t checked = 0;
  for (const std::vector<Pair>& pairs : state.committed) {
    for (const Pair& pair : pairs) {
      bool visible = false;
      for (std::size_t attempt = 0; attempt < 20; ++attempt) {
        if (ReadTransactionPair(client, pair)) {
          visible = true;
          break;
        }
        std::this_thread::sleep_for(
            std::chrono::milliseconds(100));
      }
      if (!visible) {
        throw std::runtime_error(
            "已成功事务在故障后不可见或出现半提交: " +
            pair.first + " / " + pair.second);
      }
      ++checked;
    }
  }
  std::cout << "verified committed transactions: " << checked << '\n';
}

Options ParseOptions(int argc, char** argv) {
  Options options;
  bool has_port = false;
  for (int index = 1; index < argc; ++index) {
    const std::string_view argument(argv[index]);
    const auto value_after = [&](std::string_view prefix)
        -> std::string {
      return std::string(argument.substr(prefix.size()));
    };
    if (argument.starts_with("--host=")) {
      options.host = value_after("--host=");
    } else if (argument.starts_with("--port=")) {
      const std::string value = value_after("--port=");
      std::size_t consumed = 0;
      const unsigned long parsed = std::stoul(value, &consumed);
      if (consumed != value.size() || parsed == 0 ||
          parsed > 65535) {
        throw std::invalid_argument("--port 无效");
      }
      options.port = static_cast<std::uint16_t>(parsed);
      has_port = true;
    } else if (argument.starts_with("--fault-ready=")) {
      options.fault_ready = value_after("--fault-ready=");
    } else if (argument.starts_with("--fault-done=")) {
      options.fault_done = value_after("--fault-done=");
    } else if (argument.starts_with("--workers=")) {
      options.workers = std::stoul(value_after("--workers="));
    } else if (argument.starts_with("--post-fault-transactions=")) {
      options.post_fault_transactions =
          std::stoul(value_after("--post-fault-transactions="));
    } else if (argument.starts_with("--timeout-seconds=")) {
      options.timeout = std::chrono::seconds(
          std::stoul(value_after("--timeout-seconds=")));
    } else {
      throw std::invalid_argument(
          "未知参数: " + std::string(argument));
    }
  }
  if (!has_port || options.host.empty() ||
      options.fault_ready.empty() || options.fault_done.empty() ||
      options.workers == 0 ||
      options.post_fault_transactions == 0 ||
      options.timeout.count() <= 0) {
    throw std::invalid_argument("集成测试参数不完整");
  }
  return options;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
      std::cout
          << "usage: " << argv[0]
          << " --port=PORT --fault-ready=PATH --fault-done=PATH"
          << " [--host=IP] [--workers=N]"
          << " [--post-fault-transactions=N]"
          << " [--timeout-seconds=N]\n";
      return 0;
    }
    const Options options = ParseOptions(argc, argv);
    const Clock::time_point deadline =
        Clock::now() + options.timeout;
    fs::remove(options.fault_ready);
    fs::remove(options.fault_done);

    RespClient client(options.host, options.port);
    WaitForConnection(&client, deadline);
    const std::string prefix =
        "raftproxy:integration:" + std::to_string(::getpid());
    RetryUntilSuccess(
        &client, deadline, "混合命令基线",
        [&] { RunMixedBaseline(&client, prefix); });
    RetryUntilSuccess(
        &client, deadline, "事务基线",
        [&] { RunBaselineTransaction(&client, prefix); });
    std::cout << "mixed baseline transaction passed\n";

    WorkloadState state;
    state.committed.resize(options.workers);
    state.post_fault_counts.resize(options.workers, 0);
    std::vector<std::jthread> workers;
    workers.reserve(options.workers);
    for (std::size_t worker = 0; worker < options.workers; ++worker) {
      workers.emplace_back(
          RunWorker, worker, std::cref(options), std::cref(prefix),
          &state);
    }

    while (true) {
      bool all_started = true;
      for (std::size_t worker = 0; worker < options.workers; ++worker) {
        if (!state.started.load(std::memory_order_acquire)) {
          all_started = false;
          break;
        }
      }
      if (all_started) {
        break;
      }
      if (Clock::now() >= deadline) {
        throw std::runtime_error("事务工作线程启动超时");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    try {
      WriteMarker(options.fault_ready);
      if (!WaitForMarker(options.fault_done, deadline)) {
        throw std::runtime_error("等待故障完成标记超时");
      }
    } catch (...) {
      WriteMarker(options.fault_done);
      throw;
    }
    for (std::jthread& worker : workers) {
      worker.join();
    }
    if (state.failed.load()) {
      std::lock_guard<std::mutex> lock(state.error_mutex);
      throw std::runtime_error(state.first_error);
    }

    VerifyCommittedPairs(&client, state);
    std::size_t post_fault = 0;
    for (std::size_t count : state.post_fault_counts) {
      if (count < options.post_fault_transactions) {
        throw std::runtime_error("故障后完成的事务数不足");
      }
      post_fault += count;
    }
    RequireSimpleOk(
        client.Call({"SET", prefix + ":post:set", "post-fault"}),
        "故障后 SET");
    RequireValue(
        client.Call({"GET", prefix + ":post:set"}),
        "post-fault", "故障后 GET");
    std::cout << "post-fault transactions: " << post_fault << '\n';
    std::cout << "F6.2 integration transaction test passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "full_cluster_txn_test failed: "
              << error.what() << '\n';
    return 1;
  } catch (...) {
    std::cerr << "full_cluster_txn_test failed: unknown exception\n";
    return 1;
  }
}
