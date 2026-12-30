#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "minirpc/frame.h"
#include "minirpc/status.h"

namespace minirpc {

struct CallOptions {
  // Local deadline measured from the call to submit using a monotonic clock.
  // A non-positive value disables both the local timer and the server budget.
  std::chrono::milliseconds timeout{1000};
};

struct ClientOptions {
  // Pending calls beyond this many immediately fail with RESOURCE_EXHAUSTED.
  std::size_t maxPendingRequests = 1024;
  // Largest frame body accepted from the peer (and used when sending).
  std::uint32_t maxBodyBytes = kDefaultMaxBodyBytes;
  // Uses Muduo TcpClient/Connector retry: 500 ms doubling up to 30 s.
  bool autoReconnect = true;
  // 0 disables heartbeats. A positive interval sends empty Ping frames.
  std::chrono::milliseconds heartbeatInterval{0};
  std::chrono::milliseconds heartbeatTimeout{2000};
};

struct ClientStats {
  std::uint64_t connectionGeneration = 0;
  std::uint64_t connectCalls = 0;
  std::uint64_t connectionsEstablished = 0;
  std::uint64_t disconnects = 0;
  std::uint64_t reconnects = 0;
  std::uint64_t requestsSent = 0;
  std::uint64_t responsesMatched = 0;
  std::uint64_t timeouts = 0;
  std::uint64_t lateResponses = 0;
  std::uint64_t pendingRejected = 0;
  std::uint64_t protocolErrors = 0;
  std::uint64_t heartbeatsSent = 0;
  std::uint64_t pongsReceived = 0;
  std::uint64_t heartbeatTimeouts = 0;
  std::size_t pending = 0;
  bool connected = false;
};

struct RpcOutcome {
  RpcError error;
  std::string payload;
  std::uint64_t requestId = 0;
  std::uint64_t connectionGeneration = 0;
  std::string targetEndpoint;
};

// One endpoint, one long-lived TCP connection and one request-id namespace.
// All pending-table, timer, response and disconnect transitions run on the
// channel's own Muduo EventLoop thread.
class RpcChannel {
 public:
  using Completion = std::function<void(RpcOutcome)>;

  RpcChannel(std::string host, std::uint16_t port,
             ClientOptions options = ClientOptions());
  ~RpcChannel();

  RpcChannel(const RpcChannel&) = delete;
  RpcChannel& operator=(const RpcChannel&) = delete;

  // Idempotent. Starts the I/O thread and attempts the initial connection.
  void start();

  // Waits for a live connection. Returns false on timeout or close.
  bool waitForConnected(std::chrono::milliseconds timeout);
  bool isConnected() const;

  // Thread-safe. The completion is invoked exactly once on the I/O thread;
  // it must only hand the result to a promise or otherwise return quickly.
  void submit(const std::string& service, const std::string& method,
              std::string request_payload, CallOptions options,
              Completion completion);

  // Thread-safe and idempotent. Fails every accepted pending call with
  // RPC_CLOSED (or a stronger timeout/disconnect outcome already chosen),
  // stops reconnecting and joins the I/O thread.
  void close();

  ClientStats stats() const;
  const std::string& endpoint() const;
  const ClientOptions& options() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace minirpc
