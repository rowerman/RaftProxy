#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include "raftkv/net/event_loop.h"
#include "raftproxy/server/proxy_server.h"
#include "raftproxy/server/rate_limiter.h"
#include "raftproxy/server/session_handler.h"

namespace raftproxy {
namespace {

int ConnectTo(uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }

  timeval timeout{};
  timeout.tv_sec = 2;
  ::setsockopt(
      fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
  if (::connect(
          fd, reinterpret_cast<sockaddr*>(&address),
          sizeof(address)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

bool WriteAll(int fd, std::string_view text) {
  std::size_t written = 0;
  while (written < text.size()) {
    const ssize_t count = ::send(
        fd, text.data() + written, text.size() - written,
        MSG_NOSIGNAL);
    if (count <= 0) {
      return false;
    }
    written += static_cast<std::size_t>(count);
  }
  return true;
}

std::string ReadBytes(int fd, std::size_t expected) {
  std::string result;
  result.resize(expected);
  std::size_t read_bytes = 0;
  while (read_bytes < expected) {
    const ssize_t count = ::recv(
        fd, result.data() + read_bytes, expected - read_bytes, 0);
    if (count <= 0) {
      result.resize(read_bytes);
      break;
    }
    read_bytes += static_cast<std::size_t>(count);
  }
  return result;
}

class TestSession final : public SessionHandler {
 public:
  explicit TestSession(std::size_t id) : id_(id) {}

  Task<RespValue> Execute(const RespValue& command) override {
    RespValue response;
    if (command.elements.size() == 1 &&
        command.elements[0].text == "ID") {
      response.type = RespType::kBulkString;
      response.text = std::to_string(id_);
    } else {
      response.type = RespType::kSimpleString;
      response.text = "PONG";
    }
    co_return response;
  }

 private:
  std::size_t id_;
};

class RunningProxy {
 public:
  explicit RunningProxy(TokenBucketRateLimiter* limiter) {
    created = std::make_shared<std::atomic<std::size_t>>(0);
    rate_limiter = limiter;
  }

  bool Start() {
    loop_thread = std::thread([this] {
      raftkv::EventLoop loop;
      {
        std::lock_guard<std::mutex> lock(startup_mutex);
        loop_pointer = &loop;
        loop_created = true;
      }
      startup_cv.notify_all();

      {
        std::unique_lock<std::mutex> lock(startup_mutex);
        startup_cv.wait(lock, [this] { return server_ready; });
      }
      const bool started = server->Start().ok();
      {
        std::lock_guard<std::mutex> lock(startup_mutex);
        start_finished = true;
        start_ok = started;
      }
      startup_cv.notify_all();
      if (started) {
        loop.Loop();
      }
      loop_pointer = nullptr;
    });

    raftkv::EventLoop* loop = nullptr;
    {
      std::unique_lock<std::mutex> lock(startup_mutex);
      startup_cv.wait(lock, [this] { return loop_created; });
      loop = loop_pointer;
    }

    ProxyServerOptions options;
    options.listen_ip = "127.0.0.1";
    options.port = 0;
    server = std::make_unique<ProxyServer>(
        loop, std::move(options),
        [created = created] {
          const std::size_t id =
              created->fetch_add(1, std::memory_order_relaxed) + 1;
          return std::unique_ptr<SessionHandler>(
              std::make_unique<TestSession>(id));
        },
        rate_limiter);
    {
      std::lock_guard<std::mutex> lock(startup_mutex);
      server_ready = true;
    }
    startup_cv.notify_all();

    std::unique_lock<std::mutex> lock(startup_mutex);
    startup_cv.wait(lock, [this] { return start_finished; });
    return start_ok;
  }

  void Stop() {
    if (stopped) {
      return;
    }
    stopped = true;
    server->RequestStop();
    if (loop_thread.joinable()) {
      loop_thread.join();
    }
  }

  uint16_t Port() const { return server->Port(); }
  std::size_t Created() const {
    return created->load(std::memory_order_relaxed);
  }

  ~RunningProxy() { Stop(); }

 private:
  std::shared_ptr<std::atomic<std::size_t>> created;
  TokenBucketRateLimiter* rate_limiter;
  std::unique_ptr<ProxyServer> server;
  std::thread loop_thread;
  bool stopped = false;
  std::mutex startup_mutex;
  std::condition_variable startup_cv;
  raftkv::EventLoop* loop_pointer = nullptr;
  bool loop_created = false;
  bool server_ready = false;
  bool start_finished = false;
  bool start_ok = false;
};

TEST(ProxyServerTest, KeepsPipelineResponsesOrderedAndAppliesRateLimit) {
  TokenBucketRateLimiter limiter(2, 0.0);
  RunningProxy proxy(&limiter);
  ASSERT_TRUE(proxy.Start());

  const int fd = ConnectTo(proxy.Port());
  ASSERT_GE(fd, 0);
  const std::string pipeline =
      "*1\r\n$4\r\nPING\r\n"
      "*1\r\n$4\r\nPING\r\n"
      "*1\r\n$4\r\nPING\r\n";
  ASSERT_TRUE(WriteAll(fd, pipeline));
  const std::string expected =
      "+PONG\r\n+PONG\r\n-ERR rate limit exceeded\r\n";
  EXPECT_EQ(ReadBytes(fd, expected.size()), expected);
  ::close(fd);
  proxy.Stop();
}

TEST(ProxyServerTest, CreatesIndependentSessionPerConnection) {
  TokenBucketRateLimiter limiter(100, 0.0);
  RunningProxy proxy(&limiter);
  ASSERT_TRUE(proxy.Start());

  const int first = ConnectTo(proxy.Port());
  const int second = ConnectTo(proxy.Port());
  ASSERT_GE(first, 0);
  ASSERT_GE(second, 0);
  const std::string command = "*1\r\n$2\r\nID\r\n";
  ASSERT_TRUE(WriteAll(first, command));
  ASSERT_TRUE(WriteAll(second, command));
  const std::string first_expected = "$1\r\n1\r\n";
  const std::string second_expected = "$1\r\n2\r\n";
  EXPECT_EQ(
      ReadBytes(first, first_expected.size()), first_expected);
  EXPECT_EQ(
      ReadBytes(second, second_expected.size()), second_expected);
  EXPECT_EQ(proxy.Created(), 2U);
  ::close(first);
  ::close(second);
  proxy.Stop();
}

TEST(ProxyServerTest, RejectsMalformedRespAndClosesConnection) {
  TokenBucketRateLimiter limiter(100, 0.0);
  RunningProxy proxy(&limiter);
  ASSERT_TRUE(proxy.Start());

  const int fd = ConnectTo(proxy.Port());
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(WriteAll(fd, "bad\r\n"));
  const std::string expected = "-ERR Protocol error\r\n";
  EXPECT_EQ(ReadBytes(fd, expected.size()), expected);

  char byte = 0;
  EXPECT_EQ(::recv(fd, &byte, 1, 0), 0);
  ::close(fd);
  proxy.Stop();
}

}  // namespace
}  // namespace raftproxy
