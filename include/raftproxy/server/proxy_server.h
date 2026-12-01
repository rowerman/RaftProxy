#ifndef RAFTPROXY_SERVER_PROXY_SERVER_H_
#define RAFTPROXY_SERVER_PROXY_SERVER_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "raftkv/common/status.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

class SessionHandler;
class TokenBucketRateLimiter;

struct ProxyServerOptions {
  std::string listen_ip = "127.0.0.1";
  std::uint16_t port = 6379;
  std::size_t high_water_mark = 64U * 1024U * 1024U;
};

// 管理 RESP TCP 连接、客户端会话和停服流程。
class ProxyServer {
 public:
  using SessionFactory =
      std::function<std::unique_ptr<SessionHandler>()>;

  ProxyServer(raftkv::EventLoop* loop,
              ProxyServerOptions options,
              SessionFactory session_factory,
              TokenBucketRateLimiter* rate_limiter = nullptr);
  ~ProxyServer();

  ProxyServer(const ProxyServer&) = delete;
  ProxyServer& operator=(const ProxyServer&) = delete;

  raftkv::Status Start();

  // 可从任意线程请求停服，实际关闭在 EventLoop 线程执行。
  void RequestStop();

  std::uint16_t Port() const;

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_PROXY_SERVER_H_
