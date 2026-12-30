#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "echo.pb.h"
#include "echo_service.h"
#include "minirpc/envelope.h"
#include "minirpc/frame.h"
#include "minirpc/rpc_channel.h"
#include "minirpc/rpc_client.h"
#include "minirpc/rpc_server.h"
#include "minirpc/service_registry.h"

namespace {

using minirpc::CallOptions;
using minirpc::ClientOptions;
using minirpc::ClientStats;
using minirpc::EchoReply;
using minirpc::EchoRequest;
using minirpc::RpcClient;
using minirpc::RpcClientOptions;
using minirpc::RpcOutcome;
using minirpc::RpcResult;
using minirpc::RpcServer;
using minirpc::RpcStatusCode;
using minirpc::ServerOptions;
using minirpc::ServerStats;
using minirpc::ServiceRegistry;
using minirpc_examples::EchoStub;
using namespace std::chrono_literals;

constexpr const char* kService = "minirpc.EchoService";

std::uint16_t PickFreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return 0;
  sockaddr_in address;
  std::memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(0);
  if (::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
    ::close(fd);
    return 0;
  }
  socklen_t length = sizeof(address);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
    ::close(fd);
    return 0;
  }
  const std::uint16_t port = ntohs(address.sin_port);
  ::close(fd);
  return port;
}

template <typename Predicate>
bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout = 2000ms) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return predicate();
}

class GateBoard {
 public:
  void Wait(const std::string& key) {
    std::shared_ptr<Gate> gate = GateFor(key);
    std::unique_lock<std::mutex> lock(gate->mutex);
    ++gate->entered;
    gate->cv.notify_all();
    // A timeout bounds cleanup if an assertion aborts a test while a handler
    // is still blocked. Normal tests release the gate explicitly.
    gate->cv.wait_for(lock, std::chrono::seconds(5),
                      [&gate] { return gate->open; });
  }

  bool WaitForEntered(const std::string& key, int count,
                      std::chrono::milliseconds timeout = 2000ms) {
    std::shared_ptr<Gate> gate = GateFor(key);
    std::unique_lock<std::mutex> lock(gate->mutex);
    return gate->cv.wait_for(lock, timeout,
                             [&gate, count] { return gate->entered >= count; });
  }

  void Release(const std::string& key) {
    std::shared_ptr<Gate> gate = GateFor(key);
    std::lock_guard<std::mutex> lock(gate->mutex);
    gate->open = true;
    gate->cv.notify_all();
  }

 private:
  struct Gate {
    std::mutex mutex;
    std::condition_variable cv;
    int entered = 0;
    bool open = false;
  };

  std::shared_ptr<Gate> GateFor(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::shared_ptr<Gate>& gate = gates_[key];
    if (!gate) gate = std::make_shared<Gate>();
    return gate;
  }

  std::mutex mutex_;
  std::map<std::string, std::shared_ptr<Gate>> gates_;
};

class TestServer {
 public:
  TestServer(ServerOptions options, GateBoard& gates)
      : options_(std::move(options)), gates_(gates) {
    registry_.Register<EchoRequest, EchoReply>(
        kService, "Echo", [this](const EchoRequest& request) {
          if (request.injected_error() != minirpc::RPC_OK) {
            throw minirpc::RpcException(request.injected_error(),
                                        "injected Echo error");
          }
          if (request.delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request.delay_ms()));
          }
          EchoReply reply;
          reply.set_message(request.message());
          reply.set_instance_id("test-instance");
          return reply;
        });
    registry_.Register<EchoRequest, EchoReply>(
        kService, "Block", [this](const EchoRequest& request) {
          gates_.Wait(request.message());
          EchoReply reply;
          reply.set_message("released:" + request.message());
          reply.set_instance_id("test-instance");
          return reply;
        });
    registry_.Register<EchoRequest, EchoReply>(
        kService, "ThrowsStd", [](const EchoRequest&) -> EchoReply {
          throw std::runtime_error("test business exception");
        });
    server_.reset(new RpcServer(options_, registry_));
  }

  ~TestServer() { server_->stop(); }

  bool Start(std::string* error) { return server_->start(error); }
  void Stop() { server_->stop(); }
  ServerStats stats() const { return server_->stats(); }
  bool isRunning() const { return server_->isRunning(); }

 private:
  ServerOptions options_;
  GateBoard& gates_;
  ServiceRegistry registry_;
  std::unique_ptr<RpcServer> server_;
};

std::unique_ptr<RpcClient> MakeClient(std::uint16_t port,
                                      ClientOptions channel_options = {}) {
  RpcClientOptions options;
  options.channel = channel_options;
  std::unique_ptr<RpcClient> client(new RpcClient(options));
  client->addService(kService, {minirpc::Instance{
                                  "test-instance", "127.0.0.1", port, 1}});
  return client;
}

std::string EncodeRequest(const EchoRequest& request) {
  std::string payload;
  EXPECT_TRUE(request.SerializeToString(&payload));
  return payload;
}

std::string EncodeRawRequestEnvelope(const std::string& service,
                                     const std::string& method,
                                     const std::string& payload) {
  minirpc::RequestEnvelope envelope;
  envelope.set_service(service);
  envelope.set_method(method);
  envelope.set_payload(payload);
  std::string bytes;
  EXPECT_TRUE(minirpc::EncodeRequestEnvelope(envelope, &bytes, nullptr));
  return bytes;
}

EchoRequest MessageRequest(const std::string& message,
                           std::uint32_t delay_ms = 0) {
  EchoRequest request;
  request.set_message(message);
  request.set_delay_ms(delay_ms);
  return request;
}

CallOptions Timeout(std::int64_t milliseconds) {
  CallOptions options;
  options.timeout = std::chrono::milliseconds(milliseconds);
  return options;
}

TEST(RpcIntegrationTest, SameConnectionOutOfOrderResponsesMapToCorrectFutures) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 4;
  options.maxQueueSize = 16;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  ASSERT_TRUE(client->connectAll(3000ms));
  EchoStub stub(*client);
  auto a = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("A"), Timeout(5000));
  auto b = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("B"), Timeout(5000));
  auto c = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("C"), Timeout(5000));
  ASSERT_TRUE(gates.WaitForEntered("A", 1));
  ASSERT_TRUE(gates.WaitForEntered("B", 1));
  ASSERT_TRUE(gates.WaitForEntered("C", 1));

  std::vector<std::string> completion_order;
  gates.Release("B");
  ASSERT_EQ(b.wait_for(3000ms), std::future_status::ready);
  const RpcResult<EchoReply> rb = b.get();
  ASSERT_TRUE(rb.ok()) << rb.error().message;
  EXPECT_EQ(rb.value().message(), "released:B");
  completion_order.push_back("B");

  gates.Release("C");
  ASSERT_EQ(c.wait_for(3000ms), std::future_status::ready);
  const RpcResult<EchoReply> rc = c.get();
  ASSERT_TRUE(rc.ok()) << rc.error().message;
  EXPECT_EQ(rc.value().message(), "released:C");
  completion_order.push_back("C");

  gates.Release("A");
  ASSERT_EQ(a.wait_for(3000ms), std::future_status::ready);
  const RpcResult<EchoReply> ra = a.get();
  ASSERT_TRUE(ra.ok()) << ra.error().message;
  EXPECT_EQ(ra.value().message(), "released:A");
  completion_order.push_back("A");
  EXPECT_EQ(completion_order,
            (std::vector<std::string>{"B", "C", "A"}));

  const ClientStats stats = client->stats();
  EXPECT_EQ(stats.requestsSent, 3u);
  EXPECT_EQ(stats.responsesMatched, 3u);
  EXPECT_EQ(stats.connectionsEstablished, 1u);
  EXPECT_EQ(stats.connectCalls, 1u);
  EXPECT_EQ(stats.pending, 0u);
  const std::vector<minirpc::ChannelSnapshot> snapshots =
      client->channelSnapshots();
  ASSERT_EQ(snapshots.size(), 1u);
  EXPECT_EQ(snapshots[0].endpoint,
            "127.0.0.1:" + std::to_string(options.port));
  EXPECT_EQ(snapshots[0].stats.connectionsEstablished, 1u);
  EXPECT_GT(ra.info().requestId, 0u);
  EXPECT_EQ(ra.info().connectionGeneration, 1u);
  EXPECT_EQ(ra.info().targetEndpoint, snapshots[0].endpoint);
  EXPECT_GE(ra.info().elapsed.count(), 0);
  (void)stub;
}

TEST(RpcIntegrationTest, UnknownServiceUnknownMethodInvalidArgAndExceptionsAreDistinct) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 2;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  client->addService("minirpc.MissingService",
                     {minirpc::Instance{"missing", "127.0.0.1", options.port, 1}});
  ASSERT_TRUE(client->connectAll(3000ms));
  EchoStub stub(*client);

  auto missing_service = client->CallAsync<EchoRequest, EchoReply>(
      "minirpc.MissingService", "Echo", MessageRequest("x"), Timeout(1000));
  ASSERT_EQ(missing_service.wait_for(2000ms), std::future_status::ready);
  const RpcResult<EchoReply> rs = missing_service.get();
  ASSERT_FALSE(rs.ok());
  EXPECT_EQ(rs.error().code, minirpc::RPC_UNKNOWN_SERVICE);
  EXPECT_TRUE(rs.error().remote);
  EXPECT_GT(rs.info().requestId, 0u);

  auto missing_method = client->CallAsync<EchoRequest, EchoReply>(
      kService, "NoSuchMethod", MessageRequest("x"), Timeout(1000));
  ASSERT_EQ(missing_method.wait_for(2000ms), std::future_status::ready);
  const RpcResult<EchoReply> rm = missing_method.get();
  ASSERT_FALSE(rm.ok());
  EXPECT_EQ(rm.error().code, minirpc::RPC_UNKNOWN_METHOD);
  EXPECT_TRUE(rm.error().remote);

  EchoRequest injected = MessageRequest("x");
  injected.set_injected_error(minirpc::RPC_INVALID_ARGUMENT);
  auto invalid_arg = stub.EchoAsync(injected, Timeout(1000));
  ASSERT_EQ(invalid_arg.wait_for(2000ms), std::future_status::ready);
  const RpcResult<EchoReply> ri = invalid_arg.get();
  ASSERT_FALSE(ri.ok());
  EXPECT_EQ(ri.error().code, minirpc::RPC_INVALID_ARGUMENT);
  EXPECT_TRUE(ri.error().remote);
  EXPECT_NE(ri.error().message.find("injected"), std::string::npos);

  auto thrown = client->CallAsync<EchoRequest, EchoReply>(
      kService, "ThrowsStd", MessageRequest("x"), Timeout(1000));
  ASSERT_EQ(thrown.wait_for(2000ms), std::future_status::ready);
  const RpcResult<EchoReply> rt = thrown.get();
  ASSERT_FALSE(rt.ok());
  EXPECT_EQ(rt.error().code, minirpc::RPC_INTERNAL);
  EXPECT_TRUE(rt.error().remote);
  EXPECT_NE(rt.error().message.find("test business exception"),
            std::string::npos);

  // A complete frame with a malformed request envelope stays at the request
  // layer: the server returns a structured remote error and keeps the stream
  // aligned for the following valid call.
  minirpc::RpcChannel channel("127.0.0.1", options.port);
  channel.start();
  ASSERT_TRUE(channel.waitForConnected(2000ms));
  std::promise<RpcOutcome> malformed_promise;
  std::future<RpcOutcome> malformed_future = malformed_promise.get_future();
  channel.submit(kService, "Echo", "not-a-protobuf", Timeout(1000),
                 [&malformed_promise](RpcOutcome outcome) {
                   malformed_promise.set_value(std::move(outcome));
                 });
  ASSERT_EQ(malformed_future.wait_for(2000ms), std::future_status::ready);
  const RpcOutcome malformed = malformed_future.get();
  EXPECT_EQ(malformed.error.code, minirpc::RPC_INVALID_ARGUMENT);
  EXPECT_TRUE(malformed.error.remote);
  std::promise<RpcOutcome> followup_promise;
  std::future<RpcOutcome> followup_future = followup_promise.get_future();
  channel.submit(kService, "Echo", EncodeRequest(MessageRequest("still-alive")),
                 Timeout(1000), [&followup_promise](RpcOutcome outcome) {
                   followup_promise.set_value(std::move(outcome));
                 });
  ASSERT_EQ(followup_future.wait_for(2000ms), std::future_status::ready);
  const RpcOutcome followup = followup_future.get();
  ASSERT_TRUE(followup.error.ok()) << followup.error.message;
  EchoReply followup_reply;
  ASSERT_TRUE(followup_reply.ParseFromString(followup.payload));
  EXPECT_EQ(followup_reply.message(), "still-alive");
  channel.close();
  const ServerStats server_stats = server.stats();
  EXPECT_GE(server_stats.unknownServices, 1u);
  EXPECT_GE(server_stats.unknownMethods, 1u);
  EXPECT_GE(server_stats.responsesSent, 5u);
}

class RawTcp {
 public:
  explicit RawTcp(std::uint16_t port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd_ < 0) return;
    timeval timeout;
    timeout.tv_sec = 2;
    timeout.tv_usec = 0;
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    sockaddr_in address;
    std::memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) != 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }
  ~RawTcp() {
    if (fd_ >= 0) ::close(fd_);
  }

  bool valid() const { return fd_ >= 0; }

  bool SendAll(const std::string& bytes) {
    std::size_t sent = 0;
    while (sent < bytes.size()) {
      const ssize_t n = ::send(fd_, bytes.data() + sent, bytes.size() - sent,
                               MSG_NOSIGNAL);
      if (n <= 0) return false;
      sent += static_cast<std::size_t>(n);
    }
    return true;
  }

  bool ReadExact(std::size_t size, std::string* out) {
    out->resize(size);
    std::size_t received = 0;
    while (received < size) {
      const ssize_t n = ::recv(fd_, &(*out)[received], size - received, 0);
      if (n <= 0) return false;
      received += static_cast<std::size_t>(n);
    }
    return true;
  }

  bool ReadFrame(minirpc::FrameHeader* header, std::string* body) {
    char header_bytes[minirpc::kFrameHeaderSize];
    std::string header_string;
    if (!ReadExact(sizeof(header_bytes), &header_string)) return false;
    std::string error;
    if (!minirpc::DecodeHeader(header_string.data(), header, &error)) return false;
    return ReadExact(header->payloadLength, body);
  }

  bool WaitClosed(std::chrono::milliseconds timeout) {
    pollfd descriptor;
    descriptor.fd = fd_;
    descriptor.events = POLLIN;
    descriptor.revents = 0;
    const int ready = ::poll(&descriptor, 1, static_cast<int>(timeout.count()));
    if (ready <= 0) return false;
    char byte = 0;
    return ::recv(fd_, &byte, 1, 0) == 0;
  }

 private:
  int fd_ = -1;
};

TEST(RpcIntegrationTest, MalformedEnvelopeGetsStructuredErrorAndBadHeaderCloses) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 2;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  RawTcp raw(options.port);
  ASSERT_TRUE(raw.valid());
  minirpc::FrameHeader request_header;
  request_header.type = minirpc::FrameType::kRequest;
  request_header.requestId = 701;
  ASSERT_TRUE(raw.SendAll(
      minirpc::EncodeFrame(request_header, "not-a-protobuf")));
  minirpc::FrameHeader response_header;
  std::string response_body;
  ASSERT_TRUE(raw.ReadFrame(&response_header, &response_body));
  EXPECT_EQ(response_header.type, minirpc::FrameType::kResponse);
  EXPECT_EQ(response_header.requestId, 701u);
  minirpc::ResponseEnvelope response;
  ASSERT_TRUE(minirpc::DecodeResponseEnvelope(response_body, &response, &error))
      << error;
  EXPECT_EQ(response.code(), minirpc::RPC_INVALID_ARGUMENT);
  EXPECT_NE(response.message().find("malformed request envelope"),
            std::string::npos);
  EXPECT_TRUE(WaitUntil([&server] {
    return server.stats().invalidEnvelopes >= 1;
  }));

  // The frame boundary is known, so an invalid envelope does not poison the
  // stream: the next well-formed request on the same connection succeeds.
  request_header.requestId = 702;
  ASSERT_TRUE(raw.SendAll(minirpc::EncodeFrame(
      request_header, EncodeRawRequestEnvelope(
                          kService, "Echo",
                          EncodeRequest(MessageRequest("raw-valid"))))));
  ASSERT_TRUE(raw.ReadFrame(&response_header, &response_body));
  minirpc::ResponseEnvelope valid_response;
  ASSERT_TRUE(
      minirpc::DecodeResponseEnvelope(response_body, &valid_response, &error))
      << error;
  ASSERT_EQ(valid_response.code(), minirpc::RPC_OK);
  EchoReply raw_reply;
  ASSERT_TRUE(raw_reply.ParseFromString(valid_response.payload()));
  EXPECT_EQ(raw_reply.message(), "raw-valid");

  // A malformed fixed header is fatal: consume the buffer, close, and record
  // the reason (server stats + logged warning).
  minirpc::FrameHeader bad_header;
  bad_header.type = minirpc::FrameType::kRequest;
  bad_header.requestId = 703;
  std::string bad = minirpc::EncodeHeader(bad_header);
  bad[0] = 'X';
  ASSERT_TRUE(raw.SendAll(bad));
  EXPECT_TRUE(raw.WaitClosed(2000ms));
  EXPECT_TRUE(WaitUntil([&server] {
    return server.stats().protocolErrors >= 1;
  }));
  EXPECT_EQ(server.stats().invalidEnvelopes, 1u);
}

TEST(RpcIntegrationTest, TimeoutCompletionIsExactlyOnceAndLateResponseIsIgnored) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 2;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  minirpc::RpcChannel channel("127.0.0.1", options.port);
  channel.start();
  ASSERT_TRUE(channel.waitForConnected(2000ms));
  std::atomic<int> completions{0};
  std::promise<RpcOutcome> first_promise;
  std::future<RpcOutcome> first_future = first_promise.get_future();
  channel.submit(kService, "Block", EncodeRequest(MessageRequest("timeout")),
                 Timeout(60),
                 [&completions, &first_promise](RpcOutcome outcome) {
                   completions.fetch_add(1);
                   first_promise.set_value(std::move(outcome));
                 });
  ASSERT_TRUE(gates.WaitForEntered("timeout", 1));
  ASSERT_EQ(first_future.wait_for(2000ms), std::future_status::ready);
  const RpcOutcome first = first_future.get();
  EXPECT_EQ(first.error.code, minirpc::RPC_DEADLINE_EXCEEDED);
  EXPECT_FALSE(first.error.remote);
  EXPECT_GT(first.requestId, 0u);
  EXPECT_GE(first.connectionGeneration, 1u);
  EXPECT_EQ(completions.load(), 1);
  EXPECT_TRUE(WaitUntil([&channel] { return channel.stats().pending == 0; }));

  gates.Release("timeout");
  ASSERT_TRUE(WaitUntil([&channel] {
    return channel.stats().lateResponses >= 1;
  }));
  EXPECT_EQ(completions.load(), 1);

  std::promise<RpcOutcome> second_promise;
  std::future<RpcOutcome> second_future = second_promise.get_future();
  channel.submit(kService, "Echo", EncodeRequest(MessageRequest("after-late")),
                 Timeout(2000),
                 [&completions, &second_promise](RpcOutcome outcome) {
                   completions.fetch_add(1);
                   second_promise.set_value(std::move(outcome));
                 });
  ASSERT_EQ(second_future.wait_for(2000ms), std::future_status::ready);
  const RpcOutcome second = second_future.get();
  ASSERT_TRUE(second.error.ok()) << second.error.message;
  EchoReply reply;
  ASSERT_TRUE(reply.ParseFromString(second.payload));
  EXPECT_EQ(reply.message(), "after-late");
  EXPECT_EQ(completions.load(), 2);
  EXPECT_EQ(channel.stats().lateResponses, 1u);
  channel.close();
}

TEST(RpcIntegrationTest, ResponseTimeoutAndLateArrivalRaceConvergeExactlyOnce) {
  GateBoard unused;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 4;
  options.maxQueueSize = 256;
  options.maxInFlightPerConnection = 256;
  TestServer server(options, unused);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  minirpc::RpcChannel channel("127.0.0.1", options.port);
  channel.start();
  ASSERT_TRUE(channel.waitForConnected(2000ms));
  const int kCalls = 100;
  std::atomic<int> completions{0};
  std::atomic<int> successes{0};
  std::atomic<int> timeouts{0};
  std::atomic<int> unexpected{0};
  for (int i = 0; i < kCalls; ++i) {
    EchoRequest request;
    request.set_message("race-" + std::to_string(i));
    request.set_delay_ms((i % 2 == 0) ? 5 : 0);
    const std::int64_t timeout_ms = (i % 2 == 0) ? 1 : 500;
    channel.submit(
        kService, "Echo", EncodeRequest(request), Timeout(timeout_ms),
        [&completions, &successes, &timeouts, &unexpected](RpcOutcome outcome) {
          completions.fetch_add(1);
          if (outcome.error.ok()) {
            successes.fetch_add(1);
          } else if (outcome.error.code == minirpc::RPC_DEADLINE_EXCEEDED &&
                     !outcome.error.remote) {
            timeouts.fetch_add(1);
          } else {
            unexpected.fetch_add(1);
          }
        });
  }
  ASSERT_TRUE(WaitUntil(
      [&completions, kCalls] { return completions.load() == kCalls; },
      4000ms));
  EXPECT_EQ(completions.load(), kCalls);
  EXPECT_EQ(successes.load() + timeouts.load() + unexpected.load(), kCalls);
  EXPECT_EQ(unexpected.load(), 0);
  EXPECT_GE(successes.load(), 45);
  EXPECT_GE(timeouts.load(), 40);
  ASSERT_TRUE(WaitUntil([&channel] { return channel.stats().pending == 0; }));

  std::promise<RpcOutcome> followup_promise;
  std::future<RpcOutcome> followup_future = followup_promise.get_future();
  channel.submit(kService, "Echo", EncodeRequest(MessageRequest("after-race")),
                 Timeout(2000),
                 [&followup_promise](RpcOutcome outcome) {
                   followup_promise.set_value(std::move(outcome));
                 });
  ASSERT_EQ(followup_future.wait_for(3000ms), std::future_status::ready);
  const RpcOutcome followup = followup_future.get();
  ASSERT_TRUE(followup.error.ok()) << followup.error.message;
  EXPECT_EQ(completions.load(), kCalls);
  EXPECT_EQ(channel.stats().pending, 0u);
  channel.close();
}

TEST(RpcIntegrationTest, ExecutorSaturationRejectsNewRequestAndRecovers) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 1;
  options.maxQueueSize = 1;
  options.maxInFlightPerConnection = 8;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  ASSERT_TRUE(client->connectAll(3000ms));
  EchoStub stub(*client);
  auto hold_future = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("hold"), Timeout(5000));
  ASSERT_TRUE(gates.WaitForEntered("hold", 1));

  EchoRequest queued = MessageRequest("queued");
  queued.set_delay_ms(250);
  auto queued_future = stub.EchoAsync(queued, Timeout(5000));
  ASSERT_TRUE(WaitUntil([&server] {
    return server.stats().executorQueueDepth == 1 &&
           server.stats().requestsReceived >= 2;
  }));

  const RpcResult<EchoReply> overloaded =
      stub.EchoAsync(MessageRequest("must-overload"), Timeout(1000)).get();
  ASSERT_FALSE(overloaded.ok());
  EXPECT_EQ(overloaded.error().code, minirpc::RPC_RESOURCE_EXHAUSTED);
  EXPECT_TRUE(overloaded.error().remote);
  EXPECT_NE(overloaded.error().message.find("queue"), std::string::npos);
  EXPECT_GE(server.stats().overloadRejects, 1u);
  EXPECT_EQ(server.stats().connectionLimitRejects, 0u);

  gates.Release("hold");
  ASSERT_EQ(hold_future.wait_for(3000ms), std::future_status::ready);
  ASSERT_TRUE(hold_future.get().ok());
  ASSERT_EQ(queued_future.wait_for(3000ms), std::future_status::ready);
  ASSERT_TRUE(queued_future.get().ok());

  const RpcResult<EchoReply> recovered =
      stub.EchoAsync(MessageRequest("after-overload"), Timeout(2000)).get();
  ASSERT_TRUE(recovered.ok()) << recovered.error().message;
  EXPECT_EQ(recovered.value().message(), "after-overload");
  EXPECT_TRUE(WaitUntil([&server] {
    return server.stats().executorQueueDepth == 0 &&
           server.stats().executorInFlight == 0;
  }));
}

TEST(RpcIntegrationTest, PerConnectionInFlightLimitRejectsThenRecovers) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 2;
  options.maxInFlightPerConnection = 1;
  options.maxQueueSize = 8;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  ASSERT_TRUE(client->connectAll(3000ms));
  auto hold_future = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("conn-limit"), Timeout(5000));
  ASSERT_TRUE(gates.WaitForEntered("conn-limit", 1));
  EchoStub stub(*client);
  const RpcResult<EchoReply> rejected =
      stub.EchoAsync(MessageRequest("while-one-in-flight"), Timeout(1000)).get();
  ASSERT_FALSE(rejected.ok());
  EXPECT_EQ(rejected.error().code, minirpc::RPC_RESOURCE_EXHAUSTED);
  EXPECT_TRUE(rejected.error().remote);
  EXPECT_GE(server.stats().connectionLimitRejects, 1u);
  EXPECT_EQ(server.stats().overloadRejects, 0u);

  gates.Release("conn-limit");
  ASSERT_EQ(hold_future.wait_for(3000ms), std::future_status::ready);
  ASSERT_TRUE(hold_future.get().ok());
  const RpcResult<EchoReply> recovered =
      stub.EchoAsync(MessageRequest("conn-limit-after"), Timeout(2000)).get();
  ASSERT_TRUE(recovered.ok()) << recovered.error().message;
}

TEST(RpcIntegrationTest, CloseCompletesEveryAcceptedCallerWithClosed) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 4;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  ASSERT_TRUE(client->connectAll(3000ms));
  std::vector<std::future<RpcResult<EchoReply>>> futures;
  const char* keys[] = {"close-A", "close-B", "close-C"};
  for (const char* key : keys) {
    futures.push_back(client->CallAsync<EchoRequest, EchoReply>(
        kService, "Block", MessageRequest(key), Timeout(5000)));
  }
  for (const char* key : keys) {
    ASSERT_TRUE(gates.WaitForEntered(key, 1));
  }
  const auto before_close = std::chrono::steady_clock::now();
  client->close();
  const auto close_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - before_close);
  EXPECT_LT(close_elapsed.count(), 1000);
  for (auto& future : futures) {
    ASSERT_EQ(future.wait_for(1000ms), std::future_status::ready);
    const RpcResult<EchoReply> result = future.get();
    EXPECT_FALSE(result.ok());
    EXPECT_EQ(result.error().code, minirpc::RPC_CLOSED);
    EXPECT_FALSE(result.error().remote);
  }
  for (const char* key : keys) gates.Release(key);
  server.Stop();
}

TEST(RpcIntegrationTest, HeartbeatPingsAreAnsweredAndCounted) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 2;
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  ClientOptions channel_options;
  channel_options.heartbeatInterval = std::chrono::milliseconds(20);
  channel_options.heartbeatTimeout = std::chrono::milliseconds(1000);
  std::unique_ptr<RpcClient> client = MakeClient(options.port, channel_options);
  ASSERT_TRUE(client->connectAll(3000ms));
  ASSERT_TRUE(WaitUntil([&client] {
    return client->stats().heartbeatsSent >= 2 &&
           client->stats().pongsReceived >= 2;
  }, 3000ms));
  EchoStub stub(*client);
  const RpcResult<EchoReply> result =
      stub.EchoAsync(MessageRequest("heartbeat-ok"), Timeout(1000)).get();
  ASSERT_TRUE(result.ok()) << result.error().message;
  EXPECT_GE(server.stats().pingsReceived, 2u);
  EXPECT_GE(server.stats().pongsSent, 2u);
}

TEST(RpcIntegrationTest, GracefulStopDrainsRunningAndQueuedTasksBeforeClosing) {
  GateBoard gates;
  ServerOptions options;
  options.port = PickFreePort();
  ASSERT_NE(options.port, 0);
  options.workerThreads = 1;
  options.maxQueueSize = 1;
  options.maxInFlightPerConnection = 8;
  options.shutdownDrainTimeout = std::chrono::milliseconds(2000);
  TestServer server(options, gates);
  std::string error;
  ASSERT_TRUE(server.Start(&error)) << error;

  std::unique_ptr<RpcClient> client = MakeClient(options.port);
  ASSERT_TRUE(client->connectAll(3000ms));
  auto running = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Block", MessageRequest("drain-running"), Timeout(5000));
  ASSERT_TRUE(gates.WaitForEntered("drain-running", 1));
  EchoRequest queued = MessageRequest("drain-queued");
  queued.set_delay_ms(50);
  auto queued_future = client->CallAsync<EchoRequest, EchoReply>(
      kService, "Echo", queued, Timeout(5000));
  ASSERT_TRUE(WaitUntil([&server] {
    return server.stats().executorQueueDepth == 1;
  }));

  std::thread stopper([&server] { server.Stop(); });
  EXPECT_TRUE(WaitUntil([&server] { return !server.isRunning(); }));
  gates.Release("drain-running");
  EXPECT_EQ(running.wait_for(4000ms), std::future_status::ready);
  EXPECT_EQ(queued_future.wait_for(4000ms), std::future_status::ready);
  stopper.join();
  if (running.wait_for(0ms) == std::future_status::ready) {
    const RpcResult<EchoReply> result = running.get();
    EXPECT_TRUE(result.ok()) << result.error().message;
  }
  if (queued_future.wait_for(0ms) == std::future_status::ready) {
    const RpcResult<EchoReply> result = queued_future.get();
    EXPECT_TRUE(result.ok()) << result.error().message;
  }
  EXPECT_FALSE(server.isRunning());
  EXPECT_EQ(server.stats().activeConnections, 0u);
}

}  // namespace
