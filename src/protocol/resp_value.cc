#include "raftproxy/protocol/resp_value.h"

#include <array>
#include <charconv>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "raftkv/net/buffer.h"

namespace raftproxy {
namespace {

void AppendCrlf(raftkv::Buffer* output) {
  output->Append("\r\n", 2);
}

void AppendMarker(raftkv::Buffer* output, char marker) {
  output->Append(&marker, 1);
}

template <typename Integer>
void AppendDecimal(raftkv::Buffer* output, Integer value) {
  std::array<char, 32> digits{};
  const auto [end, error] =
      std::to_chars(digits.data(), digits.data() + digits.size(), value);
  if (error != std::errc{}) {
    throw std::logic_error("RESP 整数编码失败");
  }
  output->Append(digits.data(),
                 static_cast<std::size_t>(end - digits.data()));
}

template <typename Integer>
void AppendLengthLine(raftkv::Buffer* output,
                      char prefix,
                      Integer value) {
  AppendMarker(output, prefix);
  AppendDecimal(output, value);
  AppendCrlf(output);
}

void ValidateSingleLine(std::string_view text) {
  if (text.find_first_of("\r\n") != std::string_view::npos) {
    throw std::invalid_argument("RESP 单行文本不能包含 CR 或 LF");
  }
}

void EncodeValue(const RespValue& value, raftkv::Buffer* output) {
  switch (value.type) {
    case RespType::kSimpleString:
      ValidateSingleLine(value.text);
      AppendMarker(output, '+');
      output->Append(value.text.data(), value.text.size());
      AppendCrlf(output);
      return;
    case RespType::kError:
      ValidateSingleLine(value.text);
      AppendMarker(output, '-');
      output->Append(value.text.data(), value.text.size());
      AppendCrlf(output);
      return;
    case RespType::kInteger:
      AppendLengthLine(output, ':', value.integer);
      return;
    case RespType::kBulkString:
      AppendLengthLine(output, '$', value.text.size());
      output->Append(value.text.data(), value.text.size());
      AppendCrlf(output);
      return;
    case RespType::kArray:
      AppendLengthLine(output, '*', value.elements.size());
      for (const RespValue& element : value.elements) {
        EncodeValue(element, output);
      }
      return;
    case RespType::kNull:
      output->Append("$-1\r\n", 5);
      return;
  }
  throw std::logic_error("未知 RESP 类型");
}

}  // namespace

void Encode(const RespValue& value, raftkv::Buffer* output) {
  if (output == nullptr) {
    throw std::invalid_argument("RESP 输出缓冲区不能为空");
  }
  EncodeValue(value, output);
}

RespValue MakeSimpleOk() {
  RespValue value;
  value.type = RespType::kSimpleString;
  value.text = "OK";
  return value;
}

RespValue MakeError(std::string_view message) {
  RespValue value;
  value.type = RespType::kError;
  value.text = std::string(message);
  return value;
}

}  // namespace raftproxy
