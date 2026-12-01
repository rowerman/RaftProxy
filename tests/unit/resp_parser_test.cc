#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "raftkv/net/buffer.h"
#include "raftproxy/protocol/resp_parser.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {
namespace {

void Append(raftkv::Buffer* buffer, std::string_view data) {
  buffer->Append(data.data(), data.size());
}

RespValue ParseSingle(std::string_view wire) {
  raftkv::Buffer input;
  Append(&input, wire);
  RespValue output;

  EXPECT_EQ(TryParse(&input, &output), ParseResult::kOk);
  EXPECT_EQ(input.ReadableBytes(), 0U);
  return output;
}

std::string MakeCommand(int value) {
  RespValue command;
  command.type = RespType::kArray;

  RespValue command_name;
  command_name.type = RespType::kBulkString;
  command_name.text = "SET";
  command.elements.push_back(std::move(command_name));

  RespValue key;
  key.type = RespType::kBulkString;
  key.text = "pipeline:key";
  command.elements.push_back(std::move(key));

  RespValue payload;
  payload.type = RespType::kBulkString;
  payload.text = std::to_string(value);
  command.elements.push_back(std::move(payload));

  raftkv::Buffer output;
  Encode(command, &output);
  return output.RetrieveAllAsString();
}

void ExpectCommand(const RespValue& value, int expected) {
  ASSERT_EQ(value.type, RespType::kArray);
  ASSERT_EQ(value.elements.size(), 3U);
  ASSERT_EQ(value.elements[0].type, RespType::kBulkString);
  ASSERT_EQ(value.elements[1].type, RespType::kBulkString);
  ASSERT_EQ(value.elements[2].type, RespType::kBulkString);
  EXPECT_EQ(value.elements[0].text, "SET");
  EXPECT_EQ(value.elements[1].text, "pipeline:key");
  EXPECT_EQ(value.elements[2].text, std::to_string(expected));
}

void DrainAvailable(raftkv::Buffer* input,
                    std::size_t* parsed,
                    std::size_t expected_count) {
  while (true) {
    RespValue output;
    const ParseResult result = TryParse(input, &output);
    if (result == ParseResult::kOk) {
      ExpectCommand(output, static_cast<int>(*parsed));
      ++*parsed;
      continue;
    }
    EXPECT_EQ(result, ParseResult::kIncomplete);
    EXPECT_LE(*parsed, expected_count);
    return;
  }
}

void ExpectRejected(std::string_view wire, ParseResult expected) {
  raftkv::Buffer input;
  Append(&input, wire);
  const std::size_t readable_before = input.ReadableBytes();
  RespValue output = MakeSimpleOk();

  const ParseResult result = TryParse(&input, &output);

  EXPECT_EQ(result, expected);
  EXPECT_EQ(input.ReadableBytes(), readable_before);
  ASSERT_EQ(output.type, RespType::kSimpleString);
  EXPECT_EQ(output.text, "OK");
}

TEST(RespParserTest, ParsesEveryBasicType) {
  const RespValue simple = ParseSingle("+PONG\r\n");
  EXPECT_EQ(simple.type, RespType::kSimpleString);
  EXPECT_EQ(simple.text, "PONG");

  const RespValue error = ParseSingle("-ERR bad value\r\n");
  EXPECT_EQ(error.type, RespType::kError);
  EXPECT_EQ(error.text, "ERR bad value");

  const RespValue integer = ParseSingle(":42\r\n");
  EXPECT_EQ(integer.type, RespType::kInteger);
  EXPECT_EQ(integer.integer, 42);

  const RespValue bulk = ParseSingle("$5\r\nhello\r\n");
  EXPECT_EQ(bulk.type, RespType::kBulkString);
  EXPECT_EQ(bulk.text, "hello");

  const RespValue null = ParseSingle("$-1\r\n");
  EXPECT_EQ(null.type, RespType::kNull);
}

TEST(RespParserTest, ParsesEmptyValuesAndNullArray) {
  const RespValue empty_bulk = ParseSingle("$0\r\n\r\n");
  EXPECT_EQ(empty_bulk.type, RespType::kBulkString);
  EXPECT_TRUE(empty_bulk.text.empty());

  const RespValue empty_array = ParseSingle("*0\r\n");
  EXPECT_EQ(empty_array.type, RespType::kArray);
  EXPECT_TRUE(empty_array.elements.empty());

  const RespValue null_array = ParseSingle("*-1\r\n");
  EXPECT_EQ(null_array.type, RespType::kNull);
}

TEST(RespParserTest, ParsesBinarySafeBulkString) {
  const std::string wire("$5\r\na\0b\r\n\r\n", 11);

  const RespValue value = ParseSingle(wire);

  ASSERT_EQ(value.type, RespType::kBulkString);
  EXPECT_EQ(value.text, std::string("a\0b\r\n", 5));
}

TEST(RespParserTest, ParsesNestedArrayInOrder) {
  const RespValue value = ParseSingle(
      "*3\r\n"
      ":-1\r\n"
      "*2\r\n"
      "$1\r\nx\r\n"
      "$-1\r\n"
      "+OK\r\n");

  ASSERT_EQ(value.type, RespType::kArray);
  ASSERT_EQ(value.elements.size(), 3U);
  EXPECT_EQ(value.elements[0].type, RespType::kInteger);
  EXPECT_EQ(value.elements[0].integer, -1);
  ASSERT_EQ(value.elements[1].type, RespType::kArray);
  ASSERT_EQ(value.elements[1].elements.size(), 2U);
  EXPECT_EQ(value.elements[1].elements[0].text, "x");
  EXPECT_EQ(value.elements[1].elements[1].type, RespType::kNull);
  EXPECT_EQ(value.elements[2].type, RespType::kSimpleString);
  EXPECT_EQ(value.elements[2].text, "OK");
}

TEST(RespParserTest, ParsesIntegerLimits) {
  const RespValue minimum = ParseSingle(":-9223372036854775808\r\n");
  EXPECT_EQ(minimum.integer, std::numeric_limits<std::int64_t>::min());

  const RespValue maximum = ParseSingle(":9223372036854775807\r\n");
  EXPECT_EQ(maximum.integer, std::numeric_limits<std::int64_t>::max());
}

TEST(RespParserTest, LeavesInputAndOutputUnchangedForIncompleteValue) {
  ExpectRejected("*2\r\n$1\r\na\r\n", ParseResult::kIncomplete);
  ExpectRejected("$3\r\nabc\r", ParseResult::kIncomplete);
  ExpectRejected("+OK", ParseResult::kIncomplete);
}

TEST(RespParserTest, RejectsMalformedProtocolWithoutConsumingInput) {
  ExpectRejected("?unknown\r\n", ParseResult::kProtocolError);
  ExpectRejected(":abc\r\n", ParseResult::kProtocolError);
  ExpectRejected(":9223372036854775808\r\n", ParseResult::kProtocolError);
  ExpectRejected("$-2\r\n", ParseResult::kProtocolError);
  ExpectRejected("*-2\r\n", ParseResult::kProtocolError);
  ExpectRejected("$3\r\nabcXX", ParseResult::kProtocolError);
  ExpectRejected(":1\n", ParseResult::kProtocolError);
}

TEST(RespParserTest, EnforcesResourceLimits) {
  RespParserOptions options;
  options.max_bulk_string_bytes = 3;
  raftkv::Buffer bulk_input;
  Append(&bulk_input, "$4\r\nabcd\r\n");
  RespValue output;
  EXPECT_EQ(TryParse(&bulk_input, &output, options),
            ParseResult::kProtocolError);

  options.max_array_elements = 1;
  raftkv::Buffer array_input;
  Append(&array_input, "*2\r\n+OK\r\n+OK\r\n");
  EXPECT_EQ(TryParse(&array_input, &output, options),
            ParseResult::kProtocolError);

  options = RespParserOptions{};
  options.max_nesting_depth = 1;
  raftkv::Buffer depth_input;
  Append(&depth_input, "*1\r\n*1\r\n+OK\r\n");
  EXPECT_EQ(TryParse(&depth_input, &output, options),
            ParseResult::kProtocolError);
}

TEST(RespParserTest, RejectsNullPointers) {
  RespValue output;
  raftkv::Buffer input;

  EXPECT_THROW(TryParse(nullptr, &output), std::invalid_argument);
  EXPECT_THROW(TryParse(&input, nullptr), std::invalid_argument);
}

TEST(RespParserTest, ParsesFiftyPipelineValuesOneByteAtATime) {
  constexpr std::size_t kValueCount = 50;
  std::string pipeline;
  for (std::size_t index = 0; index < kValueCount; ++index) {
    pipeline += MakeCommand(static_cast<int>(index));
  }

  raftkv::Buffer input;
  std::size_t parsed = 0;
  for (char byte : pipeline) {
    input.Append(&byte, 1);
    DrainAvailable(&input, &parsed, kValueCount);
  }

  EXPECT_EQ(parsed, kValueCount);
  EXPECT_EQ(input.ReadableBytes(), 0U);
}

TEST(RespParserTest, ParsesFiftyPipelineValuesAcrossRandomChunks) {
  constexpr std::size_t kValueCount = 50;
  std::string pipeline;
  for (std::size_t index = 0; index < kValueCount; ++index) {
    pipeline += MakeCommand(static_cast<int>(index));
  }

  std::mt19937 generator(20261201U);
  std::uniform_int_distribution<std::size_t> chunk_size(1, 17);
  raftkv::Buffer input;
  std::size_t parsed = 0;
  std::size_t offset = 0;
  while (offset < pipeline.size()) {
    const std::size_t length =
        std::min(chunk_size(generator), pipeline.size() - offset);
    Append(&input, std::string_view(pipeline).substr(offset, length));
    offset += length;
    DrainAvailable(&input, &parsed, kValueCount);
  }

  EXPECT_EQ(parsed, kValueCount);
  EXPECT_EQ(input.ReadableBytes(), 0U);
}

}  // namespace
}  // namespace raftproxy
