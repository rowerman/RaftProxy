#ifndef RAFTPROXY_PROTOCOL_RESP_PARSER_H_
#define RAFTPROXY_PROTOCOL_RESP_PARSER_H_

#include <cstddef>

#include "raftproxy/protocol/resp_value.h"

namespace raftkv {
class Buffer;
}

namespace raftproxy {

// 单个 RESP 值的增量解析结果。
enum class ParseResult {
  kOk,
  kIncomplete,
  kProtocolError,
};

// 解析器资源上限。
struct RespParserOptions {
  std::size_t max_bulk_string_bytes = 512U * 1024U * 1024U;
  std::size_t max_array_elements = 1024U * 1024U;
  std::size_t max_nesting_depth = 128U;
};

// 尝试解析一个完整 RESP 值；成功时才从 input 消费对应字节。
ParseResult TryParse(
    raftkv::Buffer* input,
    RespValue* output,
    const RespParserOptions& options = RespParserOptions{});

}  // namespace raftproxy

#endif  // RAFTPROXY_PROTOCOL_RESP_PARSER_H_
