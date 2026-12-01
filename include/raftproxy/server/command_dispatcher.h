#ifndef RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_
#define RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_

#include "raftproxy/coro/task.h"
#include "raftproxy/protocol/resp_value.h"
#include "raftproxy/server/command_executor.h"
#include "raftproxy/server/scatter_gather.h"

namespace raftproxy {

class KvBackendClient;

// 将 RESP 命令分发到 RaftKV 后端。
class CommandDispatcher final : public CommandExecutor {
 public:
  explicit CommandDispatcher(KvBackendClient* backend);

  // 执行单 Key 或多 Key 命令并返回标准 RESP 响应。
  Task<RespValue> Execute(const RespValue& command) override;

 private:
  KvBackendClient* backend_;
  ScatterGather scatter_gather_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_COMMAND_DISPATCHER_H_
