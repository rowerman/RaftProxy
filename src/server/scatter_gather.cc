#include "raftproxy/server/scatter_gather.h"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "raftproxy/common/status_or.h"
#include "raftproxy/coro/when_all.h"
#include "raftproxy/storage_client/kv_backend_client.h"

namespace raftproxy {
namespace {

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

RespValue MakeBulkString(std::string value) {
  RespValue response;
  response.type = RespType::kBulkString;
  response.text = std::move(value);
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

}  // namespace

ScatterGather::ScatterGather(KvBackendClient* backend)
    : backend_(backend) {
  if (backend_ == nullptr) {
    throw std::invalid_argument("ScatterGather 的后端不能为空");
  }
}

Task<RespValue> ScatterGather::ExecuteMGet(
    const std::vector<std::string_view>& keys) {
  try {
    std::vector<Task<StatusOr<KvResponse>>> calls;
    calls.reserve(keys.size());
    for (std::string_view key : keys) {
      calls.push_back(
          backend_->ExecuteOnKey(key, KvOperation::kGet));
    }

    std::vector<StatusOr<KvResponse>> results =
        co_await WhenAll(std::move(calls));
    RespValue response;
    response.type = RespType::kArray;
    response.elements.reserve(results.size());
    for (StatusOr<KvResponse>& result : results) {
      if (!result.ok()) {
        co_return BackendError(result.status());
      }

      KvResponse value = std::move(result).value();
      if (value.status == KvResponseStatus::kOk) {
        response.elements.push_back(
            MakeBulkString(std::move(value.value)));
      } else if (value.status == KvResponseStatus::kNotFound) {
        response.elements.emplace_back();
      } else {
        co_return BackendError(value);
      }
    }
    co_return response;
  } catch (const std::exception& error) {
    co_return MakeRedisError(
        std::string("MGET execution failed: ") + error.what());
  } catch (...) {
    co_return MakeRedisError("MGET execution failed");
  }
}

Task<RespValue> ScatterGather::ExecuteMSet(
    const std::vector<KvKeyValue>& entries) {
  try {
    // 相同 Key 按最后一次赋值执行，避免并发覆盖顺序不确定。
    std::map<std::string, std::string> latest;
    for (const KvKeyValue& entry : entries) {
      latest[entry.key] = entry.value;
    }

    std::vector<Task<StatusOr<KvResponse>>> calls;
    calls.reserve(latest.size());
    for (const auto& [key, value] : latest) {
      calls.push_back(backend_->ExecuteOnKey(
          key, KvOperation::kPut, value));
    }

    std::vector<StatusOr<KvResponse>> results =
        co_await WhenAll(std::move(calls));
    for (StatusOr<KvResponse>& result : results) {
      if (!result.ok()) {
        co_return BackendError(result.status());
      }
      KvResponse response = std::move(result).value();
      if (response.status != KvResponseStatus::kOk) {
        co_return BackendError(response);
      }
    }
    co_return MakeSimpleOk();
  } catch (const std::exception& error) {
    co_return MakeRedisError(
        std::string("MSET execution failed: ") + error.what());
  } catch (...) {
    co_return MakeRedisError("MSET execution failed");
  }
}

Task<RespValue> ScatterGather::ExecuteScan(
    std::string_view start_key,
    std::string_view end_key,
    std::size_t limit) {
  try {
    if (limit == 0) {
      co_return MakeRedisError("SCAN limit 必须大于 0");
    }
    if (!end_key.empty() && start_key >= end_key) {
      co_return MakeRedisError("SCAN 范围为空或反向");
    }

    std::string cursor(start_key);
    RespValue response;
    response.type = RespType::kArray;
    while (response.elements.size() < limit) {
      const std::size_t remaining =
          limit - response.elements.size();
      const std::size_t page_limit =
          std::min(remaining, kMaxKvScanLimit);
      StatusOr<KvScanResult> page =
          co_await backend_->ExecuteScan(
              cursor, end_key, page_limit);
      if (!page.ok()) {
        co_return BackendError(page.status());
      }

      KvScanResult scan = std::move(page).value();
      if (scan.status != KvResponseStatus::kOk) {
        KvResponse failure;
        failure.status = scan.status;
        failure.message = scan.message;
        co_return BackendError(failure);
      }

      for (KvEntry& entry : scan.entries) {
        if (response.elements.size() >= limit) {
          break;
        }
        if (!end_key.empty() && entry.key >= end_key) {
          co_return response;
        }
        response.elements.push_back(
            MakeBulkString(std::move(entry.key)));
      }
      if (response.elements.size() >= limit ||
          !scan.next_key.has_value()) {
        break;
      }
      if (*scan.next_key <= cursor) {
        co_return MakeRedisError("SCAN 未向前推进");
      }
      cursor = std::move(*scan.next_key);
    }
    co_return response;
  } catch (const std::exception& error) {
    co_return MakeRedisError(
        std::string("SCAN execution failed: ") + error.what());
  } catch (...) {
    co_return MakeRedisError("SCAN execution failed");
  }
}

}  // namespace raftproxy
