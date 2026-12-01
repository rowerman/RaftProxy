#ifndef RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_
#define RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_

#include "raftproxy/coro/task.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {

class KvBackendClient;

// 将单 Key RESP 命令分发到 RaftKV 后端。
class CommandDispatcher {
 public:
  explicit CommandDispatcher(KvBackendClient* backend);

  // 执行 GET、SET 或 DEL 并返回标准 RESP 响应。
  Task<RespValue> Execute(const RespValue& command);

 private:
  KvBackendClient* backend_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_
