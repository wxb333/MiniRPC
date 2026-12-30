#include "minirpc/envelope.h"

#include <google/protobuf/message_lite.h>

#include "minirpc/status.h"

namespace minirpc {
namespace {

bool ValidateName(const std::string& value, std::size_t max_length,
                  const char* field, std::string* error) {
  if (value.empty()) {
    if (error) *error = std::string(field) + " must not be empty";
    return false;
  }
  if (value.size() > max_length) {
    if (error) {
      *error = std::string(field) + " exceeds " + std::to_string(max_length) +
               " bytes";
    }
    return false;
  }
  if (value.find('\0') != std::string::npos) {
    if (error) *error = std::string(field) + " contains a NUL byte";
    return false;
  }
  return true;
}

}  // namespace

bool EncodeRequestEnvelope(const RequestEnvelope& envelope, std::string* out,
                           std::string* error) {
  if (!ValidateName(envelope.service(), kMaxServiceNameLength, "service",
                    error) ||
      !ValidateName(envelope.method(), kMaxMethodNameLength, "method", error)) {
    return false;
  }
  if (!envelope.SerializeToString(out)) {
    if (error) *error = "failed to serialize RequestEnvelope";
    return false;
  }
  return true;
}

bool DecodeRequestEnvelope(const std::string& bytes, RequestEnvelope* out,
                           std::string* error) {
  RequestEnvelope decoded;
  if (!decoded.ParseFromString(bytes)) {
    if (error) *error = "malformed RequestEnvelope protobuf";
    return false;
  }
  if (!ValidateName(decoded.service(), kMaxServiceNameLength, "service",
                    error) ||
      !ValidateName(decoded.method(), kMaxMethodNameLength, "method", error)) {
    return false;
  }
  if (out) *out = std::move(decoded);
  return true;
}

bool EncodeResponseEnvelope(const ResponseEnvelope& envelope, std::string* out,
                            std::string* error) {
  if (!IsValidRpcCode(static_cast<int>(envelope.code()))) {
    if (error) *error = "invalid RpcStatusCode";
    return false;
  }
  if (envelope.message().size() > kMaxErrorMessageLength) {
    if (error) *error = "response error message exceeds limit";
    return false;
  }
  if (!envelope.SerializeToString(out)) {
    if (error) *error = "failed to serialize ResponseEnvelope";
    return false;
  }
  return true;
}

bool DecodeResponseEnvelope(const std::string& bytes, ResponseEnvelope* out,
                            std::string* error) {
  ResponseEnvelope decoded;
  if (!decoded.ParseFromString(bytes)) {
    if (error) *error = "malformed ResponseEnvelope protobuf";
    return false;
  }
  if (!IsValidRpcCode(static_cast<int>(decoded.code()))) {
    if (error) *error = "response contains an invalid status code";
    return false;
  }
  if (decoded.message().size() > kMaxErrorMessageLength) {
    if (error) *error = "response error message exceeds limit";
    return false;
  }
  if (out) *out = std::move(decoded);
  return true;
}

}  // namespace minirpc
