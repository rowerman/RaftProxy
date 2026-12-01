#ifndef RAFTPROXY_TXN_MVCC_CODEC_H_
#define RAFTPROXY_TXN_MVCC_CODEC_H_

#include <cstdint>
#include <string>
#include <string_view>

#include "raftproxy/common/status_or.h"

namespace raftproxy {

// MVCC 三类物理记录。
enum class MvccRecordType {
  kLock,
  kData,
  kWrite,
};

// Write 记录中的用户操作。
enum class MvccOperation : std::uint8_t {
  kPut = 1,
  kDelete = 2,
};

// 解码后的逻辑 Key。
struct MvccKey {
  MvccRecordType type = MvccRecordType::kLock;
  std::string user_key;
  std::uint64_t timestamp = 0;
};

// Lock 记录值。
struct MvccLockRecord {
  std::string primary_key;
  std::uint64_t start_ts = 0;
  std::uint64_t ttl_ms = 0;
  std::uint64_t expire_at_ms = 0;
};

// Write 记录值；commit_ts 编码在 Write Key 中。
struct MvccWriteRecord {
  std::uint64_t start_ts = 0;
  MvccOperation operation = MvccOperation::kPut;
};

// 编码三类物理 Key。
StatusOr<std::string> EncodeLockKey(std::string_view user_key);
StatusOr<std::string> EncodeDataKey(
    std::string_view user_key, std::uint64_t start_ts);
StatusOr<std::string> EncodeWriteKey(
    std::string_view user_key, std::uint64_t commit_ts);

// 解析物理 Key；时间戳按日志顺序恢复为原值。
StatusOr<MvccKey> DecodeMvccKey(std::string_view encoded_key);

// 编码 Lock/Write 记录值。
StatusOr<std::string> EncodeLockValue(
    const MvccLockRecord& record);
StatusOr<std::string> EncodeWriteValue(
    const MvccWriteRecord& record);

// 解码 Lock/Write 记录值。
StatusOr<MvccLockRecord> DecodeLockValue(std::string_view value);
StatusOr<MvccWriteRecord> DecodeWriteValue(std::string_view value);

}  // namespace raftproxy

#endif  // RAFTPROXY_TXN_MVCC_CODEC_H_
