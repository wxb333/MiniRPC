#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include <muduo/net/Buffer.h>

namespace minirpc {

constexpr std::size_t kFrameHeaderSize = 20;
constexpr std::uint32_t kDefaultMaxBodyBytes = 4u * 1024u * 1024u;

enum class FrameType : std::uint8_t {
  kRequest = 1,
  kResponse = 2,
  kPing = 3,
  kPong = 4,
};

// Plain values decoded from the fixed 20-byte network-order header.
struct FrameHeader {
  FrameType type = FrameType::kRequest;
  std::uint16_t flags = 0;
  std::uint64_t requestId = 0;
  std::uint32_t payloadLength = 0;
};

const char* FrameTypeName(FrameType type);
const char* FrameTypeName(std::uint8_t raw_type);

// Encodes the header field by field. Never rely on C++ struct layout.
std::string EncodeHeader(FrameHeader header);
std::string EncodeFrame(const FrameHeader& header, const std::string& body);

// Validates magic, version, type, flags, non-zero request ID and empty
// Ping/Pong bodies. `data` must point to at least kFrameHeaderSize bytes.
bool DecodeHeader(const char* data, FrameHeader* header, std::string* error);

enum class FrameDecodeStatus {
  kNeedMore,        // no complete frame yet; the input buffer is untouched
  kFrame,           // one complete frame was consumed
  kProtocolError,   // the connection must be closed; buffered bytes are dropped
};

// Incremental decoder for a Muduo Buffer. It consumes at most one frame per
// call and leaves trailing bytes (including a partial next frame) untouched.
class FrameDecoder {
 public:
  explicit FrameDecoder(std::uint32_t max_body_bytes = kDefaultMaxBodyBytes);

  FrameDecodeStatus next(muduo::net::Buffer* input, FrameHeader* header,
                         std::string* body, std::string* error);

  std::uint32_t max_body_bytes() const { return max_body_bytes_; }

 private:
  std::uint32_t max_body_bytes_;
};

}  // namespace minirpc
