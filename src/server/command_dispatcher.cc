#include "raftproxy/server/command_dispatcher.h"

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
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

RespValue MakeProtocolError(std::string_view detail) {
  return MakeError("ERR Protocol error: " + SingleLine(detail));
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

RespValue BackendError(const KvResponse& response) {
  return MakeRedisError(
      response.message.empty() ? "RaftKV request failed"
                               : response.message);
}

RespValue WrongArity(std::string_view command_name) {
  return MakeRedisError(
      "wrong number of arguments for '" +
      SingleLine(command_name) + "' command");
}

}  // namespace

CommandDispatcher::CommandDispatcher(KvBackendClient* backend)
    : backend_(backend), scatter_gather_(backend) {
  if (backend_ == nullptr) {
    throw std::invalid_argument("CommandDispatcher 的后端不能为空");
  }
}

Task<RespValue> CommandDispatcher::Execute(
    const RespValue& command) {
  try {
    if (command.type != RespType::kArray ||
        command.elements.empty()) {
      co_return MakeProtocolError(
          "expected a non-empty command array");
    }
    for (const RespValue& element : command.elements) {
      if (!IsString(element)) {
        co_return MakeProtocolError(
            "command arguments must be strings");
      }
    }

    const std::string command_name =
        UpperAscii(command.elements[0].text);

    if (command_name == "GET") {
      if (command.elements.size() != 2) {
        co_return WrongArity(command_name);
      }
      StatusOr<KvResponse> result = co_await backend_->ExecuteOnKey(
          command.elements[1].text, KvOperation::kGet);
      if (!result.ok()) {
        co_return BackendError(result.status());
      }

      KvResponse response = std::move(result).value();
      if (response.status == KvResponseStatus::kOk) {
        co_return MakeBulkString(std::move(response.value));
      }
      if (response.status == KvResponseStatus::kNotFound) {
        co_return RespValue{};
      }
      co_return BackendError(response);
    }

    if (command_name == "SET") {
      if (command.elements.size() != 3) {
        co_return WrongArity(command_name);
      }
      StatusOr<KvResponse> result = co_await backend_->ExecuteOnKey(
          command.elements[1].text, KvOperation::kPut,
          command.elements[2].text);
      if (!result.ok()) {
        co_return BackendError(result.status());
      }

      KvResponse response = std::move(result).value();
      if (response.status == KvResponseStatus::kOk) {
        co_return MakeSimpleOk();
      }
      co_return BackendError(response);
    }

    if (command_name == "DEL") {
      if (command.elements.size() != 2) {
        co_return WrongArity(command_name);
      }
      StatusOr<KvResponse> result = co_await backend_->ExecuteOnKey(
          command.elements[1].text, KvOperation::kDelete);
      if (!result.ok()) {
        co_return BackendError(result.status());
      }

      KvResponse response = std::move(result).value();
      if (response.status == KvResponseStatus::kOk) {
        co_return MakeInteger(1);
      }
      if (response.status == KvResponseStatus::kNotFound) {
        co_return MakeInteger(0);
      }
      co_return BackendError(response);
    }

    if (command_name == "MGET") {
      if (command.elements.size() < 2) {
        co_return WrongArity(command_name);
      }
      std::vector<std::string_view> keys;
      keys.reserve(command.elements.size() - 1);
      for (std::size_t index = 1;
           index < command.elements.size(); ++index) {
        keys.push_back(command.elements[index].text);
      }
      co_return co_await scatter_gather_.ExecuteMGet(keys);
    }

    if (command_name == "MSET") {
      if (command.elements.size() < 3 ||
          command.elements.size() % 2 == 0) {
        co_return WrongArity(command_name);
      }
      std::vector<KvKeyValue> entries;
      entries.reserve((command.elements.size() - 1) / 2);
      for (std::size_t index = 1;
           index < command.elements.size(); index += 2) {
        entries.push_back(KvKeyValue{
            command.elements[index].text,
            command.elements[index + 1].text});
      }
      co_return co_await scatter_gather_.ExecuteMSet(entries);
    }

    if (command_name == "SCAN") {
      if (command.elements.size() != 4) {
        co_return WrongArity(command_name);
      }
      std::size_t parsed_limit = 0;
      const std::string_view limit_text = command.elements[3].text;
      const auto [end, error] = std::from_chars(
          limit_text.data(), limit_text.data() + limit_text.size(),
          parsed_limit);
      if (error != std::errc{} ||
          end != limit_text.data() + limit_text.size() ||
          parsed_limit == 0) {
        co_return MakeRedisError("SCAN limit 无效");
      }
      co_return co_await scatter_gather_.ExecuteScan(
          command.elements[1].text, command.elements[2].text,
          parsed_limit);
    }

    co_return MakeRedisError(
        "unknown command '" +
        SingleLine(command.elements[0].text) + "'");
  } catch (const std::exception& error) {
    co_return MakeRedisError(
        std::string("command execution failed: ") + error.what());
  } catch (...) {
    co_return MakeRedisError("command execution failed");
  }
}

}  // namespace raftproxy
