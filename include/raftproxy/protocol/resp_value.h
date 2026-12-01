#ifndef RAFTPROXY_PROTOCOL_RESP_VALUE_H_
#define RAFTPROXY_PROTOCOL_RESP_VALUE_H_

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace raftkv {
class Buffer;
}

namespace raftproxy {

// RESP2 响应类型；Null 统一编码为 Null BulkString。
enum class RespType {
  kSimpleString,
  kError,
  kInteger,
  kBulkString,
  kArray,
  kNull,
};

// RESP 响应值树；字段含义由 type 决定。
struct RespValue {
  RespType type = RespType::kNull;
  std::int64_t integer = 0;
  std::string text;
  std::vector<RespValue> elements;
};

// 将响应追加编码到输出缓冲区。
void Encode(const RespValue& value, raftkv::Buffer* output);

// 创建 +OK 响应。
RespValue MakeSimpleOk();

// 创建以 ERR 开头的错误响应。
RespValue MakeError(std::string_view message);

}  // namespace raftproxy

#endif  // RAFTPROXY_PROTOCOL_RESP_VALUE_H_
