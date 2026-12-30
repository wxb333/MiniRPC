#include "minirpc/frame.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace minirpc {
namespace {

constexpr char kMagic[4] = {'M', 'R', 'P', 'C'};
constexpr std::uint8_t kVersion = 1;

std::uint16_t ReadU16(const unsigned char* p) {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(p[0]) << 8) |
                                    static_cast<std::uint16_t>(p[1]));
}

std::uint32_t ReadU32(const unsigned char* p) {
  return (static_cast<std::uint32_t>(p[0]) << 24) |
         (static_cast<std::uint32_t>(p[1]) << 16) |
         (static_cast<std::uint32_t>(p[2]) << 8) |
         static_cast<std::uint32_t>(p[3]);
}

std::uint64_t ReadU64(const unsigned char* p) {
  std::uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value = (value << 8) | static_cast<std::uint64_t>(p[i]);
  }
  return value;
}

void AppendU16(std::string* out, std::uint16_t value) {
  out->push_back(static_cast<char>((value >> 8) & 0xff));
  out->push_back(static_cast<char>(value & 0xff));
}

void AppendU32(std::string* out, std::uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

void AppendU64(std::string* out, std::uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

bool IsKnownType(std::uint8_t raw) {
  return raw >= static_cast<std::uint8_t>(FrameType::kRequest) &&
         raw <= static_cast<std::uint8_t>(FrameType::kPong);
}

}  // namespace

const char* FrameTypeName(FrameType type) {
  return FrameTypeName(static_cast<std::uint8_t>(type));
}

const char* FrameTypeName(std::uint8_t raw_type) {
  switch (raw_type) {
    case 1: return "REQUEST";
    case 2: return "RESPONSE";
    case 3: return "PING";
    case 4: return "PONG";
    default: return "UNKNOWN";
  }
}

std::string EncodeHeader(FrameHeader header) {
  std::string out;
  out.reserve(kFrameHeaderSize);
  out.append(kMagic, sizeof(kMagic));
  out.push_back(static_cast<char>(kVersion));
  out.push_back(static_cast<char>(static_cast<std::uint8_t>(header.type)));
  AppendU16(&out, header.flags);
  AppendU64(&out, header.requestId);
  AppendU32(&out, header.payloadLength);
  return out;
}

std::string EncodeFrame(const FrameHeader& header, const std::string& body) {
  if (body.size() > std::numeric_limits<std::uint32_t>::max()) {
    throw std::length_error("frame body exceeds uint32 length");
  }
  FrameHeader encoded = header;
  encoded.payloadLength = static_cast<std::uint32_t>(body.size());
  std::string out = EncodeHeader(encoded);
  out.append(body);
  return out;
}

bool DecodeHeader(const char* data, FrameHeader* header, std::string* error) {
  if (data == nullptr || header == nullptr) {
    if (error) *error = "null header input";
    return false;
  }
  const unsigned char* p = reinterpret_cast<const unsigned char*>(data);
  if (std::memcmp(p, kMagic, sizeof(kMagic)) != 0) {
    if (error) *error = "bad magic";
    return false;
  }
  if (p[4] != kVersion) {
    if (error) *error = "unsupported protocol version " + std::to_string(p[4]);
    return false;
  }
  if (!IsKnownType(p[5])) {
    if (error) *error = "unknown frame type " + std::to_string(p[5]);
    return false;
  }
  FrameHeader decoded;
  decoded.type = static_cast<FrameType>(p[5]);
  decoded.flags = ReadU16(p + 6);
  decoded.requestId = ReadU64(p + 8);
  decoded.payloadLength = ReadU32(p + 16);
  if (decoded.flags != 0) {
    if (error) *error = "reserved flags must be zero";
    return false;
  }
  if (decoded.requestId == 0) {
    if (error) *error = "request id must be non-zero";
    return false;
  }
  if ((decoded.type == FrameType::kPing || decoded.type == FrameType::kPong) &&
      decoded.payloadLength != 0) {
    if (error) *error = "Ping/Pong must have an empty body";
    return false;
  }
  *header = decoded;
  return true;
}

FrameDecoder::FrameDecoder(std::uint32_t max_body_bytes)
    : max_body_bytes_(max_body_bytes) {}

FrameDecodeStatus FrameDecoder::next(muduo::net::Buffer* input,
                                     FrameHeader* header, std::string* body,
                                     std::string* error) {
  if (input == nullptr || header == nullptr || body == nullptr) {
    if (error) *error = "null FrameDecoder argument";
    return FrameDecodeStatus::kProtocolError;
  }
  if (input->readableBytes() < kFrameHeaderSize) {
    return FrameDecodeStatus::kNeedMore;
  }

  const char* bytes = input->peek();
  FrameHeader candidate;
  if (!DecodeHeader(bytes, &candidate, error)) {
    // The peer violated framing. There is no safe resynchronisation point.
    input->retrieveAll();
    return FrameDecodeStatus::kProtocolError;
  }
  if (candidate.payloadLength > max_body_bytes_) {
    if (error) {
      *error = "payload length " + std::to_string(candidate.payloadLength) +
               " exceeds max_body_bytes " + std::to_string(max_body_bytes_);
    }
    input->retrieveAll();
    return FrameDecodeStatus::kProtocolError;
  }

  const std::size_t total =
      kFrameHeaderSize + static_cast<std::size_t>(candidate.payloadLength);
  if (input->readableBytes() < total) {
    // Keep both the header and the partial body for the next read.
    return FrameDecodeStatus::kNeedMore;
  }

  input->retrieve(kFrameHeaderSize);
  body->assign(input->peek(), candidate.payloadLength);
  input->retrieve(candidate.payloadLength);
  *header = candidate;
  return FrameDecodeStatus::kFrame;
}

}  // namespace minirpc
