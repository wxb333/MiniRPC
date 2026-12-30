#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <muduo/net/Buffer.h>

#include "minirpc/envelope.h"
#include "minirpc/frame.h"

namespace {

std::string FromHex(std::string_view hex) {
  auto nibble = [](char c) -> unsigned {
    if (c >= '0' && c <= '9') return static_cast<unsigned>(c - '0');
    if (c >= 'a' && c <= 'f') return static_cast<unsigned>(c - 'a' + 10);
    if (c >= 'A' && c <= 'F') return static_cast<unsigned>(c - 'A' + 10);
    return 0;
  };
  std::string out;
  out.reserve(hex.size() / 2);
  for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
    out.push_back(static_cast<char>((nibble(hex[i]) << 4) | nibble(hex[i + 1])));
  }
  return out;
}

std::string ToHex(std::string_view bytes) {
  static const char* digits = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (unsigned char c : bytes) {
    out.push_back(digits[c >> 4]);
    out.push_back(digits[c & 0x0f]);
  }
  return out;
}

const char kEnvelopeHex[] =
    "0a136d696e697270632e4563686f5365727669636512044563686f1a02686920f403";
const char kFullFrameHex[] =
    "4d52504301010000010203040506070800000022"
    "0a136d696e697270632e4563686f5365727669636512044563686f1a02686920f403";

TEST(FrameTest, FixedHeaderBytesAndNetworkOrder) {
  minirpc::FrameHeader header;
  header.type = minirpc::FrameType::kRequest;
  header.flags = 0;
  header.requestId = 0x0102030405060708ULL;
  header.payloadLength = 0x22;

  EXPECT_EQ(ToHex(minirpc::EncodeHeader(header)),
            "4d52504301010000010203040506070800000022");
  EXPECT_EQ(minirpc::kFrameHeaderSize, 20u);
}

TEST(FrameTest, FixedCompleteSampleAndEnvelopeFields) {
  const std::string body = FromHex(kEnvelopeHex);
  ASSERT_EQ(body.size(), 34u);

  minirpc::FrameHeader header;
  header.type = minirpc::FrameType::kRequest;
  header.requestId = 0x0102030405060708ULL;
  EXPECT_EQ(ToHex(minirpc::EncodeFrame(header, body)), kFullFrameHex);

  minirpc::RequestEnvelope envelope;
  std::string error;
  ASSERT_TRUE(minirpc::DecodeRequestEnvelope(body, &envelope, &error)) << error;
  EXPECT_EQ(envelope.service(), "minirpc.EchoService");
  EXPECT_EQ(envelope.method(), "Echo");
  EXPECT_EQ(envelope.payload(), "hi");
  EXPECT_EQ(envelope.timeout_ms(), 500u);
  std::string reencoded;
  ASSERT_TRUE(minirpc::EncodeRequestEnvelope(envelope, &reencoded, &error));
  EXPECT_EQ(reencoded, body);
}

TEST(FrameTest, HeaderAndBodySampleDecode) {
  muduo::net::Buffer input;
  input.append(FromHex(kFullFrameHex));
  minirpc::FrameDecoder decoder;
  minirpc::FrameHeader header;
  std::string body;
  std::string error;
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kFrame)
      << error;
  EXPECT_EQ(header.type, minirpc::FrameType::kRequest);
  EXPECT_EQ(header.flags, 0u);
  EXPECT_EQ(header.requestId, 0x0102030405060708ULL);
  EXPECT_EQ(header.payloadLength, 34u);
  EXPECT_EQ(ToHex(body), kEnvelopeHex);
  EXPECT_EQ(input.readableBytes(), 0u);
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kNeedMore);
}

TEST(FrameTest, ByteByByteDelivery) {
  const std::string frame = FromHex(kFullFrameHex);
  muduo::net::Buffer input;
  minirpc::FrameDecoder decoder;
  minirpc::FrameHeader header;
  std::string body;
  std::string error;
  bool got_frame = false;
  for (std::size_t i = 0; i < frame.size(); ++i) {
    input.append(frame.data() + i, 1);
    const std::uint64_t before = input.readableBytes();
    const auto status = decoder.next(&input, &header, &body, &error);
    if (i + 1 == frame.size()) {
      EXPECT_EQ(status, minirpc::FrameDecodeStatus::kFrame) << error;
      got_frame = true;
    } else {
      EXPECT_EQ(status, minirpc::FrameDecodeStatus::kNeedMore);
      EXPECT_EQ(input.readableBytes(), before);
    }
  }
  EXPECT_TRUE(got_frame);
  EXPECT_EQ(input.readableBytes(), 0u);
}

TEST(FrameTest, SplitHeaderAndBodyPlusMultipleFramesAndResidualHalfFrame) {
  auto frame_for = [](std::uint64_t id, const std::string& body) {
    minirpc::FrameHeader header;
    header.type = minirpc::FrameType::kRequest;
    header.requestId = id;
    return minirpc::EncodeFrame(header, body);
  };
  const std::string one = frame_for(1, "one");
  const std::string two = frame_for(2, "two");
  const std::string three = frame_for(3, "three");

  muduo::net::Buffer input;
  input.append(one.data(), 3);  // partial header
  minirpc::FrameDecoder decoder;
  minirpc::FrameHeader header;
  std::string body;
  std::string error;
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kNeedMore);
  EXPECT_EQ(input.readableBytes(), 3u);

  input.append(one.data() + 3, one.size() - 3);
  input.append(two);
  input.append(three.data(), 10);  // header plus partial body of frame 3
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kFrame);
  EXPECT_EQ(header.requestId, 1u);
  EXPECT_EQ(body, "one");
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kFrame);
  EXPECT_EQ(header.requestId, 2u);
  EXPECT_EQ(body, "two");
  EXPECT_GT(input.readableBytes(), 0u);
  const std::size_t leftover = input.readableBytes();
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kNeedMore);
  EXPECT_EQ(input.readableBytes(), leftover);

  input.append(three.data() + 10, three.size() - 10);
  EXPECT_EQ(decoder.next(&input, &header, &body, &error),
            minirpc::FrameDecodeStatus::kFrame);
  EXPECT_EQ(header.requestId, 3u);
  EXPECT_EQ(body, "three");
  EXPECT_EQ(input.readableBytes(), 0u);
}

TEST(FrameTest, BadHeadersAreRejectedBeforeBodyAllocation) {
  const std::string valid = FromHex(kFullFrameHex);
  auto starts_with = [&valid](std::size_t prefix) {
    return valid.substr(0, prefix);
  };

  struct Case {
    std::string bytes;
    const char* expected_error;
  };
  std::vector<Case> cases;
  {
    std::string bytes = starts_with(40);
    bytes[0] = 'X';
    cases.push_back({bytes, "bad magic"});
  }
  {
    std::string bytes = starts_with(40);
    bytes[4] = 2;
    cases.push_back({bytes, "version"});
  }
  {
    std::string bytes = starts_with(40);
    bytes[5] = 9;
    cases.push_back({bytes, "type"});
  }
  {
    std::string bytes = starts_with(40);
    bytes[7] = 1;
    cases.push_back({bytes, "flags"});
  }
  {
    std::string bytes = starts_with(40);
    for (int i = 8; i < 16; ++i) bytes[i] = 0;
    cases.push_back({bytes, "request id"});
  }
  {
    std::string bytes = starts_with(40);
    bytes[5] = 3;  // Ping with a non-zero body length is illegal.
    cases.push_back({bytes, "Ping/Pong"});
  }

  for (const auto& test_case : cases) {
    muduo::net::Buffer input;
    input.append(test_case.bytes.data(), test_case.bytes.size());
    minirpc::FrameDecoder decoder;
    minirpc::FrameHeader header;
    std::string body;
    std::string error;
    EXPECT_EQ(decoder.next(&input, &header, &body, &error),
              minirpc::FrameDecodeStatus::kProtocolError);
    EXPECT_NE(error.find(test_case.expected_error), std::string::npos) << error;
    EXPECT_EQ(input.readableBytes(), 0u);
  }
}

TEST(FrameTest, BodyLimitRejectsHeaderImmediatelyAndAcceptsBoundary) {
  minirpc::FrameHeader header;
  header.type = minirpc::FrameType::kRequest;
  header.requestId = 7;
  auto frame = [&](std::size_t size) {
    return minirpc::EncodeFrame(header, std::string(size, 'x'));
  };
  {
    const std::string over = frame(59);
    muduo::net::Buffer input;
    input.append(over.data(), minirpc::kFrameHeaderSize);  // no body bytes yet
    minirpc::FrameDecoder decoder(58);
    minirpc::FrameHeader out;
    std::string body;
    std::string error;
    EXPECT_EQ(decoder.next(&input, &out, &body, &error),
              minirpc::FrameDecodeStatus::kProtocolError);
    EXPECT_NE(error.find("exceeds max_body_bytes"), std::string::npos);
    EXPECT_EQ(input.readableBytes(), 0u);
  }
  {
    const std::string boundary = frame(58);
    muduo::net::Buffer input;
    input.append(boundary);
    minirpc::FrameDecoder decoder(58);
    minirpc::FrameHeader out;
    std::string body;
    std::string error;
    EXPECT_EQ(decoder.next(&input, &out, &body, &error),
              minirpc::FrameDecodeStatus::kFrame);
    EXPECT_EQ(body.size(), 58u);
  }
}

TEST(EnvelopeTest, MalformedAndMissingFieldsAreRejectedAsRequestErrors) {
  minirpc::RequestEnvelope unused;
  std::string error;
  EXPECT_FALSE(minirpc::DecodeRequestEnvelope("not-a-protobuf", &unused, &error));
  minirpc::RequestEnvelope no_service;
  no_service.set_method("M");
  std::string encoded;
  ASSERT_TRUE(no_service.SerializeToString(&encoded));
  EXPECT_FALSE(minirpc::DecodeRequestEnvelope(encoded, &unused, &error));
  EXPECT_NE(error.find("service"), std::string::npos);

  minirpc::RequestEnvelope no_method;
  no_method.set_service("svc");
  ASSERT_TRUE(no_method.SerializeToString(&encoded));
  EXPECT_FALSE(minirpc::DecodeRequestEnvelope(encoded, &unused, &error));

  minirpc::RequestEnvelope too_long;
  too_long.set_service(std::string(minirpc::kMaxServiceNameLength + 1, 'a'));
  too_long.set_method("M");
  ASSERT_TRUE(too_long.SerializeToString(&encoded));
  EXPECT_FALSE(minirpc::DecodeRequestEnvelope(encoded, &unused, &error));

  minirpc::ResponseEnvelope response;
  response.set_code(minirpc::RPC_RESOURCE_EXHAUSTED);
  response.set_message("busy");
  ASSERT_TRUE(response.SerializeToString(&encoded));
  minirpc::ResponseEnvelope decoded_response;
  ASSERT_TRUE(minirpc::DecodeResponseEnvelope(encoded, &decoded_response, &error));
  EXPECT_EQ(decoded_response.code(), minirpc::RPC_RESOURCE_EXHAUSTED);
  EXPECT_EQ(decoded_response.message(), "busy");
}

}  // namespace
