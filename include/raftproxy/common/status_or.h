#ifndef RAFTPROXY_COMMON_STATUS_OR_H_
#define RAFTPROXY_COMMON_STATUS_OR_H_

#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>

#include "raftkv/common/status.h"

namespace raftproxy {

// 同时承载成功值或错误状态。
template <typename T>
class StatusOr {
  static_assert(!std::is_reference_v<T>);
  static_assert(!std::is_same_v<std::remove_cv_t<T>, raftkv::Status>);

 public:
  StatusOr(T value)
      : storage_(std::in_place_index<0>, std::move(value)) {}

  StatusOr(raftkv::Status status)
      : storage_(std::in_place_index<1>, std::move(status)) {
    if (std::get<1>(storage_).ok()) {
      throw std::invalid_argument("StatusOr 错误状态不能为 OK");
    }
  }

  // 成功时返回 true。
  bool ok() const noexcept {
    return storage_.index() == 0;
  }

  explicit operator bool() const noexcept { return ok(); }

  // 读取成功值；错误状态时抛出逻辑错误。
  T& value() & {
    EnsureValue();
    return std::get<0>(storage_);
  }

  const T& value() const& {
    EnsureValue();
    return std::get<0>(storage_);
  }

  T&& value() && {
    EnsureValue();
    return std::move(std::get<0>(storage_));
  }

  // 返回错误状态；成功时返回静态 OK。
  const raftkv::Status& status() const noexcept {
    if (!ok()) {
      return std::get<1>(storage_);
    }
    static const raftkv::Status kOkStatus;
    return kOkStatus;
  }

 private:
  void EnsureValue() const {
    if (!ok()) {
      throw std::logic_error("StatusOr 不包含成功值");
    }
  }

  std::variant<T, raftkv::Status> storage_;
};

}  // namespace raftproxy

#endif  // RAFTPROXY_COMMON_STATUS_OR_H_
