#include "raftproxy/server/proxy_server.h"

#include <atomic>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>

#include "raftkv/net/buffer.h"
#include "raftkv/common/slice.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/net/tcp_connection.h"
#include "raftkv/net/tcp_server.h"
#include "raftproxy/protocol/resp_parser.h"
#include "raftproxy/protocol/resp_value.h"
#include "raftproxy/server/rate_limiter.h"
#include "raftproxy/server/session_handler.h"

namespace raftproxy {

class ProxyServer::Impl {
 public:
  Impl(raftkv::EventLoop* loop,
       ProxyServerOptions options,
       SessionFactory session_factory,
       TokenBucketRateLimiter* rate_limiter)
      : loop_(loop),
        options_(std::move(options)),
        session_factory_(std::move(session_factory)),
        rate_limiter_(rate_limiter),
        tcp_server_(
            loop, "raftproxy", options_.port, 0, options_.listen_ip) {
    if (loop_ == nullptr) {
      throw std::invalid_argument("ProxyServer 的 EventLoop 不能为空");
    }
    if (options_.listen_ip.empty()) {
      throw std::invalid_argument("ProxyServer 监听地址不能为空");
    }
    if (!session_factory_) {
      throw std::invalid_argument("ProxyServer 缺少会话工厂");
    }
    if (options_.high_water_mark == 0) {
      throw std::invalid_argument("ProxyServer 高水位不能为 0");
    }
  }

  ~Impl() { ShutdownWorker(); }

  raftkv::Status Start() {
    if (started_.load()) {
      return raftkv::Status::OK();
    }
    if (stopped_.load()) {
      return raftkv::Status::InvalidArgument(
          "ProxyServer 停止后不能重新启动");
    }

    tcp_server_.SetHighWaterMark(options_.high_water_mark);
    tcp_server_.SetConnectionCallback(
        [this](const raftkv::TcpConnectionPtr& connection) {
          HandleConnection(connection);
        });
    tcp_server_.SetMessageCallback(
        [this](const raftkv::TcpConnectionPtr& connection,
               raftkv::Buffer* input) {
          HandleMessage(connection, input);
        });

    const raftkv::Status status = tcp_server_.Start();
    if (!status.ok()) {
      return status;
    }
    started_.store(true);
    shutdown_thread_ = std::jthread(
        [this](std::stop_token token) {
          {
            std::unique_lock<std::mutex> lock(stop_mutex_);
            stop_cv_.wait(
                lock, token, [] { return false; });
          }
          loop_->RunInLoop([this] { StopInLoop(); });
          {
            std::lock_guard<std::mutex> stop_lock(stop_mutex_);
            stop_scheduled_ = true;
          }
          stop_cv_.notify_all();
        });
    return raftkv::Status::OK();
  }

  void RequestStop() {
    if (shutdown_thread_.joinable()) {
      shutdown_thread_.request_stop();
    }
  }

  uint16_t Port() const { return tcp_server_.Port(); }

 private:
  class ConnectionState
      : public std::enable_shared_from_this<ConnectionState> {
   public:
    ConnectionState(
        raftkv::EventLoop* loop,
        raftkv::TcpConnectionPtr connection,
        std::unique_ptr<SessionHandler> handler,
        TokenBucketRateLimiter* rate_limiter,
        std::function<void()> remove_callback)
        : loop_(loop),
          connection_(std::move(connection)),
          handler_(std::move(handler)),
          rate_limiter_(rate_limiter),
          remove_callback_(std::move(remove_callback)) {}

    void OnMessage(raftkv::Buffer* input) {
      while (connection_->Connected()) {
        RespValue command;
        const ParseResult result = TryParse(input, &command);
        if (result == ParseResult::kIncomplete) {
          break;
        }
        if (result == ParseResult::kProtocolError) {
          Send(MakeError("ERR Protocol error"));
          connection_->ForceClose();
          return;
        }
        commands_.push_back(std::move(command));
      }
      StartDrain();
    }

    void OnConnectionClosed() {
      closing_ = true;
      commands_.clear();
      if (drain_task_.has_value() && !drain_task_->Done()) {
        return;
      }
      RemoveSession();
    }

   private:
    class FinishDrainAwaiter {
     public:
      FinishDrainAwaiter(
          raftkv::EventLoop* loop,
          std::shared_ptr<ConnectionState> self)
          : loop_(loop), self_(std::move(self)) {}

      bool await_ready() const noexcept { return false; }

      void await_suspend(std::coroutine_handle<>) {
        std::shared_ptr<ConnectionState> self = std::move(self_);
        ConnectionState* state = self.get();
        loop_->QueueInLoop(
            [state, self = std::move(self)] {
              state->FinishDrain();
            });
      }

      void await_resume() const noexcept {}

     private:
      raftkv::EventLoop* loop_;
      std::shared_ptr<ConnectionState> self_;
    };

    void StartDrain() {
      if (drain_task_.has_value() && !drain_task_->Done()) {
        return;
      }
      if (drain_task_.has_value()) {
        drain_task_.reset();
      }
      if (commands_.empty() || !connection_->Connected()) {
        return;
      }

      drain_task_.emplace(Drain());
      drain_task_->Resume();
    }

    Task<void> Drain() {
      while (!closing_ && connection_->Connected() &&
             !commands_.empty()) {
        RespValue command = std::move(commands_.front());
        commands_.pop_front();

        RespValue response;
        if (rate_limiter_ != nullptr && !rate_limiter_->Allow()) {
          response = MakeError("ERR rate limit exceeded");
        } else {
          try {
            response = co_await handler_->Execute(command);
          } catch (const std::exception& error) {
            response = MakeError(
                std::string("ERR session execution failed: ") +
                error.what());
          } catch (...) {
            response = MakeError(
                "ERR session execution failed");
          }
        }
        Send(response);
      }
      co_await FinishDrainAwaiter(
          loop_, shared_from_this());
    }

    void FinishDrain() {
      drain_task_.reset();
      if (closing_ || !connection_->Connected()) {
        RemoveSession();
        return;
      }
      StartDrain();
    }

    void RemoveSession() {
      if (remove_callback_) {
        auto callback = std::move(remove_callback_);
        callback();
      }
    }

    void Send(const RespValue& response) {
      raftkv::Buffer output;
      Encode(response, &output);
      connection_->Send(
          raftkv::Slice(output.Peek(), output.ReadableBytes()));
    }

    raftkv::EventLoop* loop_;
    raftkv::TcpConnectionPtr connection_;
    std::unique_ptr<SessionHandler> handler_;
    TokenBucketRateLimiter* rate_limiter_;
    std::function<void()> remove_callback_;
    std::deque<RespValue> commands_;
    std::optional<Task<void>> drain_task_;
    bool closing_ = false;
  };

  using SessionMap = std::unordered_map<
      std::string, std::shared_ptr<ConnectionState>>;

  std::shared_ptr<ConnectionState> FindSession(
      const raftkv::TcpConnectionPtr& connection) {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    const auto iterator = sessions_.find(connection->Name());
    return iterator == sessions_.end() ? nullptr : iterator->second;
  }

  void HandleConnection(
      const raftkv::TcpConnectionPtr& connection) {
    if (!connection->Connected()) {
      std::shared_ptr<ConnectionState> session =
          FindSession(connection);
      if (session != nullptr) {
        session->OnConnectionClosed();
      }
      return;
    }

    std::unique_ptr<SessionHandler> handler;
    try {
      handler = session_factory_();
    } catch (...) {
      connection->ForceClose();
      return;
    }
    if (handler == nullptr) {
      connection->ForceClose();
      return;
    }

    const std::string connection_name = connection->Name();
    auto session = std::make_shared<ConnectionState>(
        loop_, connection, std::move(handler), rate_limiter_,
        [this, connection_name] {
          std::lock_guard<std::mutex> lock(sessions_mutex_);
          sessions_.erase(connection_name);
        });
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    sessions_.insert_or_assign(connection->Name(), std::move(session));
  }

  void HandleMessage(
      const raftkv::TcpConnectionPtr& connection,
      raftkv::Buffer* input) {
    std::shared_ptr<ConnectionState> session = FindSession(connection);
    if (session == nullptr) {
      connection->ForceClose();
      return;
    }
    session->OnMessage(input);
  }

  void StopInLoop() {
    if (stopped_.exchange(true)) {
      return;
    }
    tcp_server_.Stop();
    {
      std::lock_guard<std::mutex> lock(sessions_mutex_);
      sessions_.clear();
    }
    {
      std::unique_lock<std::mutex> lock(stop_mutex_);
      stop_cv_.wait(lock, [this] { return stop_scheduled_; });
    }
    started_.store(false);
    loop_->Quit();
  }

  void ShutdownWorker() {
    if (shutdown_thread_.joinable()) {
      shutdown_thread_.request_stop();
      shutdown_thread_.join();
    }
  }

  raftkv::EventLoop* loop_;
  ProxyServerOptions options_;
  SessionFactory session_factory_;
  TokenBucketRateLimiter* rate_limiter_;
  raftkv::TcpServer tcp_server_;
  std::mutex sessions_mutex_;
  SessionMap sessions_;
  std::atomic<bool> started_{false};
  std::atomic<bool> stopped_{false};
  std::mutex stop_mutex_;
  std::condition_variable_any stop_cv_;
  bool stop_scheduled_ = false;
  std::jthread shutdown_thread_;
};

ProxyServer::ProxyServer(
    raftkv::EventLoop* loop,
    ProxyServerOptions options,
    SessionFactory session_factory,
    TokenBucketRateLimiter* rate_limiter)
    : impl_(std::make_unique<Impl>(
          loop, std::move(options), std::move(session_factory),
          rate_limiter)) {}

ProxyServer::~ProxyServer() = default;

raftkv::Status ProxyServer::Start() {
  return impl_->Start();
}

void ProxyServer::RequestStop() {
  impl_->RequestStop();
}

uint16_t ProxyServer::Port() const {
  return impl_->Port();
}

}  // namespace raftproxy
