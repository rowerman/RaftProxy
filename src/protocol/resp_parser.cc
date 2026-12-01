#include "raftproxy/protocol/resp_parser.h"

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "raftkv/net/buffer.h"

namespace raftproxy {
namespace {

enum class LineResult {
  kOk,
  kIncomplete,
  kProtocolError,
};

// 尚未收齐子项的数组。
struct ArrayFrame {
  RespValue value;
  std::size_t remaining = 0;
};

// 读取一条以 CRLF 结束的协议行；成功时推进 position。
LineResult ReadLine(std::string_view input,
                    std::size_t* position,
                    std::string_view* line) {
  std::size_t cursor = *position;
  while (cursor < input.size()) {
    const char current = input[cursor];
    if (current == '\r') {
      if (cursor + 1 == input.size()) {
        return LineResult::kIncomplete;
      }
      if (input[cursor + 1] != '\n') {
        return LineResult::kProtocolError;
      }
      *line = input.substr(*position, cursor - *position);
      *position = cursor + 2;
      return LineResult::kOk;
    }
    if (current == '\n') {
      return LineResult::kProtocolError;
    }
    ++cursor;
  }
  return LineResult::kIncomplete;
}

// 严格解析完整十进制整数行。
LineResult ParseInteger(std::string_view line, std::int64_t* output) {
  if (line.empty()) {
    return LineResult::kProtocolError;
  }
  const auto [end, error] =
      std::from_chars(line.data(), line.data() + line.size(), *output);
  if (error != std::errc{} || end != line.data() + line.size()) {
    return LineResult::kProtocolError;
  }
  return LineResult::kOk;
}

ParseResult ToParseResult(LineResult result) {
  switch (result) {
    case LineResult::kOk:
      return ParseResult::kOk;
    case LineResult::kIncomplete:
      return ParseResult::kIncomplete;
    case LineResult::kProtocolError:
      return ParseResult::kProtocolError;
  }
  return ParseResult::kProtocolError;
}

}  // namespace

ParseResult TryParse(raftkv::Buffer* input,
                     RespValue* output,
                     const RespParserOptions& options) {
  if (input == nullptr || output == nullptr) {
    throw std::invalid_argument("RESP 输入和输出不能为空");
  }

  const std::string_view data(input->Peek(), input->ReadableBytes());
  std::size_t position = 0;
  std::vector<ArrayFrame> array_stack;
  RespValue completed;
  bool has_completed = false;

  while (true) {
    if (!has_completed) {
      if (position == data.size()) {
        return ParseResult::kIncomplete;
      }

      const char marker = data[position++];
      std::string_view line;
      std::int64_t number = 0;

      switch (marker) {
        case '+':
        case '-': {
          const ParseResult line_result =
              ToParseResult(ReadLine(data, &position, &line));
          if (line_result != ParseResult::kOk) {
            return line_result;
          }
          completed = RespValue{};
          completed.type = marker == '+' ? RespType::kSimpleString
                                          : RespType::kError;
          completed.text.assign(line.data(), line.size());
          has_completed = true;
          break;
        }
        case ':': {
          const ParseResult line_result =
              ToParseResult(ReadLine(data, &position, &line));
          if (line_result != ParseResult::kOk) {
            return line_result;
          }
          if (ParseInteger(line, &number) != LineResult::kOk) {
            return ParseResult::kProtocolError;
          }
          completed = RespValue{};
          completed.type = RespType::kInteger;
          completed.integer = number;
          has_completed = true;
          break;
        }
        case '$': {
          const ParseResult line_result =
              ToParseResult(ReadLine(data, &position, &line));
          if (line_result != ParseResult::kOk) {
            return line_result;
          }
          if (ParseInteger(line, &number) != LineResult::kOk ||
              number < -1) {
            return ParseResult::kProtocolError;
          }
          if (number == -1) {
            completed = RespValue{};
            has_completed = true;
            break;
          }
          if (static_cast<std::uint64_t>(number) >
              options.max_bulk_string_bytes) {
            return ParseResult::kProtocolError;
          }

          const std::size_t length = static_cast<std::size_t>(number);
          if (length > data.size() - position) {
            return ParseResult::kIncomplete;
          }
          const std::size_t content_end = position + length;
          if (content_end == data.size()) {
            return ParseResult::kIncomplete;
          }
          if (data[content_end] != '\r') {
            return ParseResult::kProtocolError;
          }
          if (content_end + 1 == data.size()) {
            return ParseResult::kIncomplete;
          }
          if (data[content_end + 1] != '\n') {
            return ParseResult::kProtocolError;
          }

          completed = RespValue{};
          completed.type = RespType::kBulkString;
          completed.text.assign(data.data() + position, length);
          position = content_end + 2;
          has_completed = true;
          break;
        }
        case '*': {
          const ParseResult line_result =
              ToParseResult(ReadLine(data, &position, &line));
          if (line_result != ParseResult::kOk) {
            return line_result;
          }
          if (ParseInteger(line, &number) != LineResult::kOk ||
              number < -1) {
            return ParseResult::kProtocolError;
          }
          if (number == -1) {
            completed = RespValue{};
            has_completed = true;
            break;
          }
          if (static_cast<std::uint64_t>(number) >
              options.max_array_elements) {
            return ParseResult::kProtocolError;
          }
          if (number == 0) {
            completed = RespValue{};
            completed.type = RespType::kArray;
            has_completed = true;
            break;
          }
          if (array_stack.size() >= options.max_nesting_depth) {
            return ParseResult::kProtocolError;
          }

          ArrayFrame frame;
          frame.value.type = RespType::kArray;
          frame.remaining = static_cast<std::size_t>(number);
          array_stack.push_back(std::move(frame));
          continue;
        }
        default:
          return ParseResult::kProtocolError;
      }
    }

    if (array_stack.empty()) {
      *output = std::move(completed);
      input->Retrieve(position);
      return ParseResult::kOk;
    }

    ArrayFrame& parent = array_stack.back();
    parent.value.elements.push_back(std::move(completed));
    --parent.remaining;
    has_completed = false;

    if (parent.remaining == 0) {
      completed = std::move(parent.value);
      array_stack.pop_back();
      has_completed = true;
    }
  }
}

}  // namespace raftproxy
