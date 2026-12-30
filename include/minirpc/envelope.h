#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "minirpc.pb.h"

namespace minirpc {

constexpr std::size_t kMaxServiceNameLength = 128;
constexpr std::size_t kMaxMethodNameLength = 128;
constexpr std::size_t kMaxErrorMessageLength = 4096;

// Envelope encoding/decoding is kept separate from framing: a malformed
// envelope is a request-level error, whereas a malformed header is fatal to
// the connection.
bool EncodeRequestEnvelope(const RequestEnvelope& envelope, std::string* out,
                           std::string* error);
bool DecodeRequestEnvelope(const std::string& bytes, RequestEnvelope* out,
                           std::string* error);
bool EncodeResponseEnvelope(const ResponseEnvelope& envelope, std::string* out,
                            std::string* error);
bool DecodeResponseEnvelope(const std::string& bytes, ResponseEnvelope* out,
                            std::string* error);

}  // namespace minirpc
