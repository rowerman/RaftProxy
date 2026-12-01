#ifndef RAFTPROXY_SERVER_SESSION_HANDLER_H_
#define RAFTPROXY_SERVER_SESSION_HANDLER_H_

#include "raftproxy/coro/task.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {

// 单个客户端连接的 RESP 命令处理器。
class SessionHandler {
 public:
  virtual ~SessionHandler() = default;

  virtual Task<RespValue> Execute(const RespValue& command) = 0;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_SESSION_HANDLER_H_
