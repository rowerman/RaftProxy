#ifndef RAFTPROXY_ROUTE_REGION_CACHE_H_
#define RAFTPROXY_ROUTE_REGION_CACHE_H_

#include <cstdint>
#include <memory>
#include <string_view>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/task.h"
#include "raftproxy/route/pd_client.h"

namespace raftkv {
class EventLoop;
}

namespace raftproxy {

// 缓存中的 Region 路由与 PD 返回的完整路由一致。
using CachedRegion = RegionRoute;

// Region 路由缓存；实例方法必须在 PdClient 所属 EventLoop 线程调用。
class RegionCache {
 public:
  RegionCache(raftkv::EventLoop* loop, PdClient* pd_client);
  ~RegionCache();

  RegionCache(const RegionCache&) = delete;
  RegionCache& operator=(const RegionCache&) = delete;

  // 查询 Key 所属 Region，缓存未命中时向 PD 刷新。
  Task<StatusOr<CachedRegion>> LocateKey(std::string_view key);

  // 删除旧路由并刷新 key_hint 所属 Region。
  Task<StatusOr<CachedRegion>> InvalidateAndRefresh(
      uint64_t region_id, std::string_view key_hint);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_ROUTE_REGION_CACHE_H_
