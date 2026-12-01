#ifndef RAFTPROXY_SERVER_COMMAND_EXECUTOR_H_
#define RAFTPROXY_SERVER_COMMAND_EXECUTOR_H_

#include "raftproxy/coro/task.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {

// 执行一条解析后的 RESP 命令。
class CommandExecutor {
 public:
  virtual ~CommandExecutor() = default;

  virtual Task<RespValue> Execute(const RespValue& command) = 0;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_COMMAND_EXECUTOR_H_
