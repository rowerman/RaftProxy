#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "raftkv/net/buffer.h"
#include "raftproxy/protocol/resp_value.h"

namespace raftproxy {
namespace {

RespValue TextValue(RespType type, std::string text) {
  RespValue value;
  value.type = type;
  value.text = std::move(text);
  return value;
}

RespValue IntegerValue(std::int64_t integer) {
  RespValue value;
  value.type = RespType::kInteger;
  value.integer = integer;
  return value;
}

RespValue BulkValue(std::string text) {
  return TextValue(RespType::kBulkString, std::move(text));
}

RespValue ArrayValue(std::vector<RespValue> elements) {
  RespValue value;
  value.type = RespType::kArray;
  value.elements = std::move(elements);
  return value;
}

std::string EncodeToString(const RespValue& value) {
  raftkv::Buffer output;
  Encode(value, &output);
  return output.RetrieveAllAsString();
}

TEST(RespValueTest, EncodesEveryBasicType) {
  EXPECT_EQ(EncodeToString(TextValue(RespType::kSimpleString, "PONG")),
            "+PONG\r\n");
  EXPECT_EQ(EncodeToString(TextValue(RespType::kError, "ERR bad value")),
            "-ERR bad value\r\n");
  EXPECT_EQ(EncodeToString(IntegerValue(42)), ":42\r\n");
  EXPECT_EQ(EncodeToString(BulkValue("hello")), "$5\r\nhello\r\n");
  EXPECT_EQ(EncodeToString(RespValue()), "$-1\r\n");
}

TEST(RespValueTest, EncodesEmptyValues) {
  EXPECT_EQ(EncodeToString(BulkValue("")), "$0\r\n\r\n");
  EXPECT_EQ(EncodeToString(ArrayValue({})), "*0\r\n");
  EXPECT_EQ(EncodeToString(TextValue(RespType::kSimpleString, "")), "+\r\n");
}

TEST(RespValueTest, EncodesBinarySafeBulkString) {
  const std::string payload("a\0b\r\n", 5);

  const std::string encoded = EncodeToString(BulkValue(payload));

  ASSERT_EQ(encoded.size(), 11U);
  EXPECT_EQ(encoded, std::string("$5\r\na\0b\r\n\r\n", 11));
}

TEST(RespValueTest, EncodesNestedArrayInOrder) {
  std::vector<RespValue> nested;
  nested.push_back(BulkValue("x"));
  nested.push_back(RespValue());

  std::vector<RespValue> elements;
  elements.push_back(IntegerValue(-1));
  elements.push_back(ArrayValue(std::move(nested)));
  elements.push_back(MakeSimpleOk());

  EXPECT_EQ(EncodeToString(ArrayValue(std::move(elements))),
            "*3\r\n"
            ":-1\r\n"
            "*2\r\n"
            "$1\r\nx\r\n"
            "$-1\r\n"
            "+OK\r\n");
}

TEST(RespValueTest, EncodesIntegerLimits) {
  EXPECT_EQ(EncodeToString(IntegerValue(std::numeric_limits<std::int64_t>::min())),
            ":-9223372036854775808\r\n");
  EXPECT_EQ(EncodeToString(IntegerValue(std::numeric_limits<std::int64_t>::max())),
            ":9223372036854775807\r\n");
}

TEST(RespValueTest, ProvidesCommonResponseFactories) {
  EXPECT_EQ(EncodeToString(MakeSimpleOk()), "+OK\r\n");
  EXPECT_EQ(EncodeToString(MakeError("ERR invalid")),
            "-ERR invalid\r\n");
}

TEST(RespValueTest, AppendsToExistingOutput) {
  raftkv::Buffer output;
  output.Append("prefix", 6);

  Encode(MakeSimpleOk(), &output);

  EXPECT_EQ(output.RetrieveAllAsString(), "prefix+OK\r\n");
}

TEST(RespValueTest, RejectsInvalidEncodingInputs) {
  EXPECT_THROW(Encode(RespValue(), nullptr), std::invalid_argument);

  raftkv::Buffer output;
  EXPECT_THROW(
      Encode(TextValue(RespType::kSimpleString, "bad\nvalue"), &output),
      std::invalid_argument);
  EXPECT_THROW(Encode(TextValue(RespType::kError, "bad\rvalue"), &output),
               std::invalid_argument);

  RespValue unknown;
  unknown.type = static_cast<RespType>(255);
  EXPECT_THROW(Encode(unknown, &output), std::logic_error);
}

}  // namespace
}  // namespace raftproxy
