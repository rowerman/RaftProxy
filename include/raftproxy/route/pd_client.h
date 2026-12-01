#ifndef RAFTPROXY_ROUTE_PD_CLIENT_H_
#define RAFTPROXY_ROUTE_PD_CLIENT_H_

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

// Region 路由及其当前 Leader Store。
struct RegionRoute {
  uint64_t region_id = 0;
  std::string start_key;
  std::string end_key;
  uint64_t epoch_conf_ver = 0;
  uint64_t epoch_version = 0;
  uint64_t leader_peer_id = 0;
  uint64_t leader_store_id = 0;
  std::string leader_address;
};

// PD RPC 客户端的连接与重试配置。
struct PdClientOptions {
  std::string endpoint;
  uint64_t rpc_timeout_ms = 2000;
  uint64_t retry_interval_ms = 10;
  uint32_t max_attempts = 200;
  uint32_t max_redirects = 3;
};

// 查询 Region 路由；实例方法必须在 EventLoop 线程调用。
class PdClient {
 public:
  PdClient(raftkv::EventLoop* loop, PdClientOptions options);
  ~PdClient();

  PdClient(const PdClient&) = delete;
  PdClient& operator=(const PdClient&) = delete;

  Task<StatusOr<RegionRoute>> GetRegionByKey(std::string_view key);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

// 获取单次 PD TSO；实例方法必须在 EventLoop 线程调用。
class TsoClient {
 public:
  TsoClient(raftkv::EventLoop* loop, PdClientOptions options);
  ~TsoClient();

  TsoClient(const TsoClient&) = delete;
  TsoClient& operator=(const TsoClient&) = delete;

  Task<StatusOr<uint64_t>> GetTimestamp();

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_ROUTE_PD_CLIENT_H_
