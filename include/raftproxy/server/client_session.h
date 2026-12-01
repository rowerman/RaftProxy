#ifndef RAFTPROXY_SERVER_CLIENT_SESSION_H_
#define RAFTPROXY_SERVER_CLIENT_SESSION_H_

#include <cstddef>
#include <memory>
#include <stdexcept>
#include <vector>

#include "raftproxy/server/command_executor.h"
#include "raftproxy/server/session_handler.h"
#include "raftproxy/txn/txn_context.h"
#include "raftproxy/txn/txn_coordinator.h"

namespace raftproxy {

// 将 Redis MULTI/EXEC 命令映射到单会话分布式事务。
class ClientSession final : public SessionHandler {
 public:
  ClientSession(CommandExecutor* command_executor,
                TxnTimestampOracle* timestamp_oracle,
                TxnBackend* txn_backend,
                TxnLockResolver* lock_resolver,
                TxnCoordinator* txn_coordinator);
  ~ClientSession() override = default;

  ClientSession(const ClientSession&) = delete;
  ClientSession& operator=(const ClientSession&) = delete;

  Task<RespValue> Execute(const RespValue& command) override;

  bool transaction_active() const noexcept {
    return transaction_ != nullptr;
  }
  bool transaction_dirty() const noexcept { return dirty_; }
  std::size_t queued_commands() const noexcept {
    return queued_commands_.size();
  }

 private:
  Task<RespValue> BeginTransaction();
  Task<RespValue> ExecuteTransaction();
  Task<RespValue> ExecuteQueued(const RespValue& command);
  RespValue DiscardTransaction();

  CommandExecutor* command_executor_;
  TxnTimestampOracle* timestamp_oracle_;
  TxnBackend* txn_backend_;
  TxnLockResolver* lock_resolver_;
  TxnCoordinator* txn_coordinator_;
  std::unique_ptr<TxnContext> transaction_;
  std::vector<RespValue> queued_commands_;
  bool dirty_ = false;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_SERVER_CLIENT_SESSION_H_
