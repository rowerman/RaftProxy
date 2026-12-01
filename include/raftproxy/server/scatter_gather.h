#ifndef RAFTPROXY_SERVER_SCATTER_GATHER_H_
#define RAFTPROXY_SERVER_SCATTER_GATHER_H_

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "raftproxy/coro/task.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {

class KvBackendClient;

struct KvKeyValue {
  std::string key;
  std::string value;
};

// 并发执行多 Key 请求并按客户端顺序归并。
class ScatterGather {
 public:
  explicit ScatterGather(KvBackendClient* backend);

  Task<RespValue> ExecuteMGet(
      const std::vector<std::string_view>& keys);
  Task<RespValue> ExecuteMSet(
      const std::vector<KvKeyValue>& entries);
  Task<RespValue> ExecuteScan(
      std::string_view start_key,
      std::string_view end_key,
      std::size_t limit);

 private:
  KvBackendClient* backend_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_SCATTER_GATHER_H_
