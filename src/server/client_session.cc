#include "raftproxy/server/client_session.h"

#include <cstddef>
#include <exception>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/storage_client/kv_backend_client.h"

namespace raftproxy {
namespace {

bool IsString(const RespValue& value) {
  return value.type == RespType::kBulkString ||
         value.type == RespType::kSimpleString;
}

std::string UpperAscii(std::string_view text) {
  std::string result(text);
  for (char& character : result) {
    if (character >= 'a' && character <= 'z') {
      character = static_cast<char>(character - 'a' + 'A');
    }
  }
  return result;
}

std::string SingleLine(std::string_view text) {
  std::string result(text);
  for (char& character : result) {
    if (character == '\r' || character == '\n') {
      character = ' ';
    }
  }
  return result;
}

RespValue MakeRedisError(std::string_view detail) {
  return MakeError("ERR " + SingleLine(detail));
}

RespValue MakeSimpleString(std::string value) {
  RespValue response;
  response.type = RespType::kSimpleString;
  response.text = std::move(value);
  return response;
}

RespValue MakeBulkString(std::string value) {
  RespValue response;
  response.type = RespType::kBulkString;
  response.text = std::move(value);
  return response;
}

RespValue MakeInteger(std::int64_t value) {
  RespValue response;
  response.type = RespType::kInteger;
  response.integer = value;
  return response;
}

RespValue BackendError(const raftkv::Status& status) {
  return MakeRedisError(
      status.message().empty() ? status.ToString() : status.message());
}

RespValue WrongArity(std::string_view command_name) {
  return MakeRedisError(
      "wrong number of arguments for '" +
      SingleLine(command_name) + "' command");
}

bool ValidTransactionCommand(
    const RespValue& command, const std::string& name) {
  if (name == "GET") {
    return command.elements.size() == 2;
  }
  if (name == "SET") {
    return command.elements.size() == 3;
  }
  if (name == "DEL") {
    return command.elements.size() == 2;
  }
  if (name == "MGET") {
    return command.elements.size() >= 2;
  }
  if (name == "MSET") {
    return command.elements.size() >= 3 &&
           command.elements.size() % 2 == 1;
  }
  return false;
}

}  // namespace

ClientSession::ClientSession(
    CommandExecutor* command_executor,
    TxnTimestampOracle* timestamp_oracle,
    TxnBackend* txn_backend,
    TxnLockResolver* lock_resolver,
    TxnCoordinator* txn_coordinator)
    : command_executor_(command_executor),
      timestamp_oracle_(timestamp_oracle),
      txn_backend_(txn_backend),
      lock_resolver_(lock_resolver),
      txn_coordinator_(txn_coordinator) {
  if (command_executor_ == nullptr) {
    throw std::invalid_argument("ClientSession 缺少命令执行器");
  }
  if (timestamp_oracle_ == nullptr) {
    throw std::invalid_argument("ClientSession 缺少时间戳服务");
  }
  if (txn_backend_ == nullptr) {
    throw std::invalid_argument("ClientSession 缺少事务后端");
  }
  if (lock_resolver_ == nullptr) {
    throw std::invalid_argument("ClientSession 缺少锁解析器");
  }
  if (txn_coordinator_ == nullptr) {
    throw std::invalid_argument("ClientSession 缺少事务协调器");
  }
}

Task<RespValue> ClientSession::Execute(
    const RespValue& command) {
  try {
    if (command.type != RespType::kArray ||
        command.elements.empty()) {
      co_return MakeRedisError(
          "Protocol error: expected a non-empty command array");
    }
    for (const RespValue& element : command.elements) {
      if (!IsString(element)) {
        co_return MakeRedisError(
            "Protocol error: command arguments must be strings");
      }
    }

    const std::string name = UpperAscii(command.elements[0].text);
    const bool begins_transaction =
        name == "MULTI" || name == "BEGIN";
    const bool ends_transaction =
        name == "EXEC" || name == "COMMIT";
    const bool discards_transaction =
        name == "DISCARD" || name == "ROLLBACK";
    const bool transaction_control =
        begins_transaction || ends_transaction ||
        discards_transaction;
    if (transaction_control && command.elements.size() != 1) {
      if (transaction_active()) {
        dirty_ = true;
      }
      co_return WrongArity(name);
    }

    if (!transaction_active()) {
      if (begins_transaction) {
        co_return co_await BeginTransaction();
      }
      if (ends_transaction) {
        co_return MakeRedisError(
            "EXEC without MULTI");
      }
      if (discards_transaction) {
        co_return MakeRedisError(
            "DISCARD without MULTI");
      }
      co_return co_await command_executor_->Execute(command);
    }

    if (begins_transaction) {
      co_return MakeRedisError("MULTI calls can not be nested");
    }
    if (ends_transaction) {
      co_return co_await ExecuteTransaction();
    }
    if (discards_transaction) {
      co_return DiscardTransaction();
    }
    if (!ValidTransactionCommand(command, name)) {
      dirty_ = true;
      co_return MakeRedisError(
          "command '" + SingleLine(name) +
          "' is not allowed or has invalid arity in MULTI");
    }

    queued_commands_.push_back(command);
    co_return MakeSimpleString("QUEUED");
  } catch (const std::exception& error) {
    if (transaction_ != nullptr) {
      transaction_->MarkRolledBack();
      transaction_.reset();
      queued_commands_.clear();
      dirty_ = false;
    }
    co_return MakeRedisError(
        std::string("session execution failed: ") + error.what());
  } catch (...) {
    if (transaction_ != nullptr) {
      transaction_->MarkRolledBack();
      transaction_.reset();
      queued_commands_.clear();
      dirty_ = false;
    }
    co_return MakeRedisError("session execution failed");
  }
}

Task<RespValue> ClientSession::BeginTransaction() {
  auto transaction = std::make_unique<TxnContext>(
      timestamp_oracle_, txn_backend_, lock_resolver_);
  const raftkv::Status status = co_await transaction->Begin();
  if (!status.ok()) {
    co_return BackendError(status);
  }

  transaction_ = std::move(transaction);
  queued_commands_.clear();
  dirty_ = false;
  co_return MakeSimpleOk();
}

Task<RespValue> ClientSession::ExecuteTransaction() {
  if (dirty_) {
    transaction_->MarkRolledBack();
    transaction_.reset();
    queued_commands_.clear();
    dirty_ = false;
    co_return MakeError(
        "EXECABORT Transaction discarded because of previous errors");
  }

  RespValue results;
  results.type = RespType::kArray;
  results.elements.reserve(queued_commands_.size());
  for (const RespValue& command : queued_commands_) {
    results.elements.push_back(
        co_await ExecuteQueued(command));
  }
  queued_commands_.clear();

  if (transaction_->Writes().empty()) {
    transaction_->MarkRolledBack();
    transaction_.reset();
    co_return results;
  }

  raftkv::Status status =
      co_await txn_coordinator_->Prewrite(transaction_.get());
  if (!status.ok()) {
    transaction_->MarkRolledBack();
    transaction_.reset();
    co_return BackendError(status);
  }

  status = co_await txn_coordinator_->Commit(transaction_.get());
  if (!status.ok()) {
    if (transaction_->active()) {
      transaction_->MarkRolledBack();
    }
    transaction_.reset();
    co_return BackendError(status);
  }

  transaction_.reset();
  co_return results;
}

Task<RespValue> ClientSession::ExecuteQueued(
    const RespValue& command) {
  const std::string name = UpperAscii(command.elements[0].text);
  if (name == "GET") {
    StatusOr<TxnGetResult> result =
        co_await transaction_->Get(command.elements[1].text);
    if (!result.ok()) {
      co_return BackendError(result.status());
    }
    if (!result.value().found) {
      co_return RespValue{};
    }
    co_return MakeBulkString(std::move(result).value().value);
  }

  if (name == "SET") {
    const raftkv::Status status = transaction_->Set(
        command.elements[1].text, command.elements[2].text);
    co_return status.ok() ? MakeSimpleOk() : BackendError(status);
  }

  if (name == "DEL") {
    StatusOr<TxnGetResult> current =
        co_await transaction_->Get(command.elements[1].text);
    if (!current.ok()) {
      co_return BackendError(current.status());
    }
    const raftkv::Status status =
        transaction_->Delete(command.elements[1].text);
    if (!status.ok()) {
      co_return BackendError(status);
    }
    co_return MakeInteger(current.value().found ? 1 : 0);
  }

  if (name == "MGET") {
    RespValue response;
    response.type = RespType::kArray;
    response.elements.reserve(command.elements.size() - 1);
    for (std::size_t index = 1;
         index < command.elements.size(); ++index) {
      StatusOr<TxnGetResult> result = co_await transaction_->Get(
          command.elements[index].text);
      if (!result.ok()) {
        response.elements.push_back(BackendError(result.status()));
      } else if (!result.value().found) {
        response.elements.emplace_back();
      } else {
        response.elements.push_back(
            MakeBulkString(std::move(result).value().value));
      }
    }
    co_return response;
  }

  for (std::size_t index = 1;
       index < command.elements.size(); index += 2) {
    const raftkv::Status status = transaction_->Set(
        command.elements[index].text,
        command.elements[index + 1].text);
    if (!status.ok()) {
      co_return BackendError(status);
    }
  }
  co_return MakeSimpleOk();
}

RespValue ClientSession::DiscardTransaction() {
  const raftkv::Status status = transaction_->MarkRolledBack();
  transaction_.reset();
  queued_commands_.clear();
  dirty_ = false;
  return status.ok() ? MakeSimpleOk() : BackendError(status);
}

}  // namespace raftproxy
