#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include "raftproxy/txn/mvcc_codec.h"

namespace raftproxy {
namespace {

void AppendUint64BigEndian(
    std::uint64_t value, std::string* output) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    output->push_back(
        static_cast<char>((value >> shift) & 0xffU));
  }
}

TEST(MvccCodecTest, EncodesAndDecodesLockDataAndWriteKeys) {
  const StatusOr<std::string> lock_key =
      EncodeLockKey("account:alice");
  ASSERT_TRUE(lock_key.ok());
  EXPECT_EQ(lock_key.value(), "L_account:alice");

  const StatusOr<MvccKey> decoded_lock =
      DecodeMvccKey(lock_key.value());
  ASSERT_TRUE(decoded_lock.ok());
  EXPECT_EQ(decoded_lock.value().type, MvccRecordType::kLock);
  EXPECT_EQ(decoded_lock.value().user_key, "account:alice");
  EXPECT_EQ(decoded_lock.value().timestamp, 0U);

  const StatusOr<std::string> data_key =
      EncodeDataKey("account:alice", 42);
  ASSERT_TRUE(data_key.ok());
  const StatusOr<MvccKey> decoded_data =
      DecodeMvccKey(data_key.value());
  ASSERT_TRUE(decoded_data.ok());
  EXPECT_EQ(decoded_data.value().type, MvccRecordType::kData);
  EXPECT_EQ(decoded_data.value().user_key, "account:alice");
  EXPECT_EQ(decoded_data.value().timestamp, 42U);

  const StatusOr<std::string> write_key =
      EncodeWriteKey("account:alice", 77);
  ASSERT_TRUE(write_key.ok());
  const StatusOr<MvccKey> decoded_write =
      DecodeMvccKey(write_key.value());
  ASSERT_TRUE(decoded_write.ok());
  EXPECT_EQ(decoded_write.value().type, MvccRecordType::kWrite);
  EXPECT_EQ(decoded_write.value().user_key, "account:alice");
  EXPECT_EQ(decoded_write.value().timestamp, 77U);
}

TEST(MvccCodecTest, PreservesUnderscoresAndBinaryBytesInUserKey) {
  const std::string user_key("a_b_\0c", 6);
  const StatusOr<std::string> encoded =
      EncodeDataKey(user_key, 9);
  ASSERT_TRUE(encoded.ok());

  const StatusOr<MvccKey> decoded =
      DecodeMvccKey(encoded.value());
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded.value().type, MvccRecordType::kData);
  EXPECT_EQ(decoded.value().user_key, user_key);
  EXPECT_EQ(decoded.value().timestamp, 9U);
}

TEST(MvccCodecTest, SortsNewestTimestampFirstForSameUserKey) {
  std::vector<std::uint64_t> timestamps{5, 30, 1, 19, 100};
  std::vector<std::string> data_keys;
  std::vector<std::string> write_keys;
  data_keys.reserve(timestamps.size());
  write_keys.reserve(timestamps.size());
  for (std::uint64_t timestamp : timestamps) {
    StatusOr<std::string> data =
        EncodeDataKey("user:42", timestamp);
    StatusOr<std::string> write =
        EncodeWriteKey("user:42", timestamp);
    ASSERT_TRUE(data.ok());
    ASSERT_TRUE(write.ok());
    data_keys.push_back(std::move(data).value());
    write_keys.push_back(std::move(write).value());
  }

  std::sort(data_keys.begin(), data_keys.end());
  std::sort(write_keys.begin(), write_keys.end());
  for (const std::vector<std::string>* keys :
       {&data_keys, &write_keys}) {
    ASSERT_EQ(keys->size(), timestamps.size());
    std::uint64_t previous = 100;
    for (const std::string& key : *keys) {
      const StatusOr<MvccKey> decoded = DecodeMvccKey(key);
      ASSERT_TRUE(decoded.ok());
      EXPECT_LE(decoded.value().timestamp, previous);
      previous = decoded.value().timestamp;
    }
    EXPECT_EQ(previous, 1U);
  }
}

TEST(MvccCodecTest, RejectsInvalidKeys) {
  EXPECT_FALSE(EncodeLockKey("").ok());
  EXPECT_FALSE(EncodeDataKey("", 1).ok());
  EXPECT_FALSE(EncodeWriteKey("key", 0).ok());
  EXPECT_FALSE(DecodeMvccKey("").ok());
  EXPECT_FALSE(DecodeMvccKey("X_key").ok());
  EXPECT_FALSE(DecodeMvccKey("L_").ok());
  EXPECT_FALSE(DecodeMvccKey("D_key").ok());
  EXPECT_FALSE(DecodeMvccKey("D_key_short").ok());
}

TEST(MvccCodecTest, EncodesAndDecodesLockValue) {
  MvccLockRecord input;
  input.primary_key = "L_account:alice";
  input.start_ts = 101;
  input.ttl_ms = 3000;
  input.expire_at_ms = 3101;

  const StatusOr<std::string> encoded =
      EncodeLockValue(input);
  ASSERT_TRUE(encoded.ok());
  const StatusOr<MvccLockRecord> decoded =
      DecodeLockValue(encoded.value());
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded.value().primary_key, input.primary_key);
  EXPECT_EQ(decoded.value().start_ts, input.start_ts);
  EXPECT_EQ(decoded.value().ttl_ms, input.ttl_ms);
  EXPECT_EQ(decoded.value().expire_at_ms, input.expire_at_ms);
}

TEST(MvccCodecTest, DecodesLegacyLockWithoutExpiry) {
  std::string legacy;
  legacy.push_back(static_cast<char>(1));
  AppendUint64BigEndian(101, &legacy);
  AppendUint64BigEndian(3000, &legacy);
  legacy.append("primary");

  const StatusOr<MvccLockRecord> decoded =
      DecodeLockValue(legacy);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded.value().start_ts, 101U);
  EXPECT_EQ(decoded.value().ttl_ms, 3000U);
  EXPECT_EQ(decoded.value().expire_at_ms, 0U);
  EXPECT_EQ(decoded.value().primary_key, "primary");
}

TEST(MvccCodecTest, RejectsCurrentLockWithoutExpiry) {
  std::string current;
  current.push_back(static_cast<char>(2));
  AppendUint64BigEndian(101, &current);
  AppendUint64BigEndian(3000, &current);
  AppendUint64BigEndian(0, &current);
  current.append("primary");

  const StatusOr<MvccLockRecord> decoded =
      DecodeLockValue(current);
  ASSERT_FALSE(decoded.ok());
  EXPECT_EQ(decoded.status().code(), raftkv::Code::kCorruption);
}

TEST(MvccCodecTest, EncodesAndDecodesWriteValue) {
  MvccWriteRecord input;
  input.start_ts = 202;
  input.operation = MvccOperation::kDelete;

  const StatusOr<std::string> encoded =
      EncodeWriteValue(input);
  ASSERT_TRUE(encoded.ok());
  const StatusOr<MvccWriteRecord> decoded =
      DecodeWriteValue(encoded.value());
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded.value().start_ts, input.start_ts);
  EXPECT_EQ(decoded.value().operation, input.operation);
}

TEST(MvccCodecTest, RejectsInvalidRecordValues) {
  MvccLockRecord invalid_lock;
  invalid_lock.primary_key = "L_key";
  invalid_lock.start_ts = 0;
  invalid_lock.ttl_ms = 1;
  invalid_lock.expire_at_ms = 1;
  EXPECT_FALSE(EncodeLockValue(invalid_lock).ok());
  invalid_lock.start_ts = 1;
  invalid_lock.expire_at_ms = 0;
  EXPECT_FALSE(EncodeLockValue(invalid_lock).ok());

  MvccWriteRecord invalid_write;
  invalid_write.start_ts = 1;
  invalid_write.operation =
      static_cast<MvccOperation>(99);
  EXPECT_FALSE(EncodeWriteValue(invalid_write).ok());

  EXPECT_FALSE(DecodeLockValue("").ok());
  EXPECT_FALSE(DecodeLockValue("bad").ok());
  EXPECT_FALSE(DecodeWriteValue("").ok());
  EXPECT_FALSE(DecodeWriteValue("bad").ok());
}

}  // namespace
}  // namespace raftproxy
