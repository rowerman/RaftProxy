#include "raftproxy/txn/mvcc_codec.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

namespace raftproxy {
namespace {

constexpr std::string_view kLockPrefix = "L_";
constexpr std::string_view kDataPrefix = "D_";
constexpr std::string_view kWritePrefix = "W_";
constexpr std::size_t kTimestampSize = sizeof(std::uint64_t);
constexpr char kTimestampSeparator = '_';
constexpr unsigned char kLockValueVersion = 2;
constexpr unsigned char kLegacyLockValueVersion = 1;
constexpr unsigned char kWriteValueVersion = 1;

void AppendUint64BigEndian(
    std::uint64_t value, std::string* output) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    output->push_back(
        static_cast<char>((value >> shift) & 0xffU));
  }
}

std::uint64_t ReadUint64BigEndian(std::string_view value) {
  std::uint64_t result = 0;
  for (unsigned char byte : value) {
    result = (result << 8) | byte;
  }
  return result;
}

StatusOr<std::string> EncodeTimestampKey(
    std::string_view prefix, std::string_view user_key,
    std::uint64_t timestamp) {
  if (user_key.empty()) {
    return raftkv::Status::InvalidArgument("MVCC 用户 Key 不能为空");
  }
  if (timestamp == 0) {
    return raftkv::Status::InvalidArgument("MVCC 时间戳不能为 0");
  }

  std::string encoded;
  encoded.reserve(prefix.size() + user_key.size() + 1 +
                  kTimestampSize);
  encoded.append(prefix);
  encoded.append(user_key);
  encoded.push_back(kTimestampSeparator);
  AppendUint64BigEndian(
      std::numeric_limits<std::uint64_t>::max() - timestamp,
      &encoded);
  return encoded;
}

}  // namespace

StatusOr<std::string> EncodeLockKey(std::string_view user_key) {
  if (user_key.empty()) {
    return raftkv::Status::InvalidArgument("MVCC 用户 Key 不能为空");
  }
  std::string encoded;
  encoded.reserve(kLockPrefix.size() + user_key.size());
  encoded.append(kLockPrefix);
  encoded.append(user_key);
  return encoded;
}

StatusOr<std::string> EncodeDataKey(
    std::string_view user_key, std::uint64_t start_ts) {
  return EncodeTimestampKey(kDataPrefix, user_key, start_ts);
}

StatusOr<std::string> EncodeWriteKey(
    std::string_view user_key, std::uint64_t commit_ts) {
  return EncodeTimestampKey(kWritePrefix, user_key, commit_ts);
}

StatusOr<MvccKey> DecodeMvccKey(std::string_view encoded_key) {
  MvccKey decoded;
  if (encoded_key.starts_with(kLockPrefix)) {
    if (encoded_key.size() == kLockPrefix.size()) {
      return raftkv::Status::InvalidArgument("MVCC Lock Key 缺少用户 Key");
    }
    decoded.type = MvccRecordType::kLock;
    decoded.user_key.assign(encoded_key.substr(kLockPrefix.size()));
    return decoded;
  }

  if (encoded_key.starts_with(kDataPrefix)) {
    decoded.type = MvccRecordType::kData;
  } else if (encoded_key.starts_with(kWritePrefix)) {
    decoded.type = MvccRecordType::kWrite;
  } else {
    return raftkv::Status::InvalidArgument("未知的 MVCC Key 前缀");
  }

  constexpr std::size_t kMinSize =
      2 + 1 + kTimestampSize;
  if (encoded_key.size() < kMinSize ||
      encoded_key[encoded_key.size() - kTimestampSize - 1] !=
          kTimestampSeparator) {
    return raftkv::Status::InvalidArgument(
        "MVCC 时间戳 Key 格式无效");
  }

  const std::size_t user_key_end =
      encoded_key.size() - kTimestampSize - 1;
  decoded.user_key.assign(
      encoded_key.substr(2, user_key_end - 2));
  if (decoded.user_key.empty()) {
    return raftkv::Status::InvalidArgument("MVCC 用户 Key 不能为空");
  }

  const std::uint64_t inverted = ReadUint64BigEndian(
      encoded_key.substr(encoded_key.size() - kTimestampSize));
  decoded.timestamp =
      std::numeric_limits<std::uint64_t>::max() - inverted;
  if (decoded.timestamp == 0) {
    return raftkv::Status::InvalidArgument("MVCC 时间戳不能为 0");
  }
  return decoded;
}

StatusOr<std::string> EncodeLockValue(
    const MvccLockRecord& record) {
  if (record.primary_key.empty()) {
    return raftkv::Status::InvalidArgument(
        "MVCC Lock 的 Primary Key 不能为空");
  }
  if (record.start_ts == 0) {
    return raftkv::Status::InvalidArgument("MVCC 时间戳不能为 0");
  }
  if (record.ttl_ms == 0) {
    return raftkv::Status::InvalidArgument("MVCC Lock TTL 不能为 0");
  }
  if (record.expire_at_ms == 0) {
    return raftkv::Status::InvalidArgument(
        "MVCC Lock 过期时间不能为 0");
  }

  std::string encoded;
  encoded.reserve(1 + 3 * sizeof(std::uint64_t) +
                  record.primary_key.size());
  encoded.push_back(static_cast<char>(kLockValueVersion));
  AppendUint64BigEndian(record.start_ts, &encoded);
  AppendUint64BigEndian(record.ttl_ms, &encoded);
  AppendUint64BigEndian(record.expire_at_ms, &encoded);
  encoded.append(record.primary_key);
  return encoded;
}

StatusOr<std::string> EncodeWriteValue(
    const MvccWriteRecord& record) {
  if (record.start_ts == 0) {
    return raftkv::Status::InvalidArgument("MVCC 时间戳不能为 0");
  }
  if (record.operation != MvccOperation::kPut &&
      record.operation != MvccOperation::kDelete) {
    return raftkv::Status::InvalidArgument("MVCC Write 操作无效");
  }

  std::string encoded;
  encoded.reserve(1 + sizeof(std::uint64_t) + 1);
  encoded.push_back(static_cast<char>(kWriteValueVersion));
  AppendUint64BigEndian(record.start_ts, &encoded);
  encoded.push_back(
      static_cast<char>(record.operation));
  return encoded;
}

StatusOr<MvccLockRecord> DecodeLockValue(
    std::string_view value) {
  if (value.empty()) {
    return raftkv::Status::Corruption("MVCC Lock 记录值已损坏");
  }

  const auto version = static_cast<unsigned char>(value[0]);
  constexpr std::size_t kLegacyFixedSize =
      1 + 2 * sizeof(std::uint64_t);
  constexpr std::size_t kCurrentFixedSize =
      1 + 3 * sizeof(std::uint64_t);
  if ((version == kLegacyLockValueVersion &&
       value.size() <= kLegacyFixedSize) ||
      (version == kLockValueVersion &&
       value.size() <= kCurrentFixedSize) ||
      (version != kLegacyLockValueVersion &&
       version != kLockValueVersion)) {
    return raftkv::Status::Corruption("MVCC Lock 记录值已损坏");
  }

  MvccLockRecord record;
  record.start_ts = ReadUint64BigEndian(value.substr(1, 8));
  record.ttl_ms = ReadUint64BigEndian(value.substr(9, 8));
  if (version == kLockValueVersion) {
    record.expire_at_ms =
        ReadUint64BigEndian(value.substr(17, 8));
    record.primary_key.assign(value.substr(kCurrentFixedSize));
  } else {
    record.primary_key.assign(value.substr(kLegacyFixedSize));
  }
  if (record.start_ts == 0 || record.ttl_ms == 0 ||
      (version == kLockValueVersion && record.expire_at_ms == 0)) {
    return raftkv::Status::Corruption(
        "MVCC Lock 记录字段无效");
  }
  return record;
}

StatusOr<MvccWriteRecord> DecodeWriteValue(
    std::string_view value) {
  constexpr std::size_t kEncodedSize =
      1 + sizeof(std::uint64_t) + 1;
  if (value.size() != kEncodedSize ||
      static_cast<unsigned char>(value[0]) != kWriteValueVersion) {
    return raftkv::Status::Corruption("MVCC Write 记录值已损坏");
  }

  MvccWriteRecord record;
  record.start_ts = ReadUint64BigEndian(value.substr(1, 8));
  record.operation =
      static_cast<MvccOperation>(
          static_cast<unsigned char>(value[9]));
  if (record.start_ts == 0 ||
      (record.operation != MvccOperation::kPut &&
       record.operation != MvccOperation::kDelete)) {
    return raftkv::Status::Corruption(
        "MVCC Write 记录内容无效");
  }
  return record;
}

}  // namespace raftproxy
