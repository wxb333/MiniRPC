#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "minirpc.pb.h"

namespace minirpc {

using RpcCode = RpcStatusCode;

// Error information is always attached to a failed call. `remote == false`
// means the failure was produced by this process (timeout, disconnect, ...).
struct RpcError {
  RpcStatusCode code = RPC_OK;
  bool remote = false;
  std::string message;

  bool ok() const { return code == RPC_OK; }

  static RpcError Ok() { return RpcError{}; }

  static RpcError Local(RpcStatusCode code_arg, std::string text) {
    RpcError error;
    error.code = code_arg;
    error.remote = false;
    error.message = std::move(text);
    return error;
  }

  static RpcError Remote(RpcStatusCode code_arg, std::string text) {
    RpcError error;
    error.code = code_arg;
    error.remote = true;
    error.message = std::move(text);
    return error;
  }
};

// A stable, readable spelling useful in logs and the demo output.
const char* RpcCodeName(RpcStatusCode code);

bool IsValidRpcCode(int value);

// Per-call metadata for logs, demo output and diagnostics. On early local
// failures (for example a discovery miss) requestId is zero.
struct RpcCallInfo {
  std::uint64_t requestId = 0;
  std::uint64_t connectionGeneration = 0;
  std::string targetEndpoint;
  std::chrono::microseconds elapsed{0};
};

// Typed result returned through std::future. A failed result never carries a
// value; a successful result always does.
template <typename T>
class RpcResult {
 public:
  RpcResult()
      : error_(RpcError::Local(RPC_UNKNOWN, "uninitialized RpcResult")) {}

  static RpcResult Success(T value, RpcCallInfo info = RpcCallInfo()) {
    RpcResult result;
    result.error_ = RpcError::Ok();
    result.value_.emplace(std::move(value));
    result.info_ = std::move(info);
    return result;
  }

  static RpcResult Failure(RpcError error, RpcCallInfo info = RpcCallInfo()) {
    RpcResult result;
    result.error_ = std::move(error);
    result.value_.reset();
    result.info_ = std::move(info);
    return result;
  }

  bool ok() const { return error_.code == RPC_OK && value_.has_value(); }

  const T& value() const& {
    if (!value_) {
      throw std::logic_error("RpcResult::value() called without a value");
    }
    return *value_;
  }
  T& value() & {
    if (!value_) {
      throw std::logic_error("RpcResult::value() called without a value");
    }
    return *value_;
  }
  T&& value() && {
    if (!value_) {
      throw std::logic_error("RpcResult::value() called without a value");
    }
    return std::move(*value_);
  }

  const RpcError& error() const { return error_; }
  const RpcCallInfo& info() const { return info_; }

 private:
  RpcError error_;
  std::optional<T> value_;
  RpcCallInfo info_;
};

// A handler may throw RpcException to choose the status code returned to the
// caller. Other std::exception types become RPC_INTERNAL.
class RpcException : public std::runtime_error {
 public:
  RpcException(RpcStatusCode code, const std::string& message)
      : std::runtime_error(message), code_(code), message_(message) {}

  RpcStatusCode code() const { return code_; }
  const std::string& message() const { return message_; }

 private:
  RpcStatusCode code_;
  std::string message_;
};

}  // namespace minirpc
