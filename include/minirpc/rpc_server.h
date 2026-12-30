#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "minirpc/frame.h"

namespace minirpc {

class ServiceRegistry;

struct ServerOptions {
  std::string listenAddress = "127.0.0.1";
  std::uint16_t port = 50051;
  std::string name = "MiniRPC";
  // Bounded business executor.
  std::size_t workerThreads = 4;
  std::size_t maxQueueSize = 256;
  // Resource limits. Every complete frame is bounded before any body buffer
  // is allocated.
  std::uint32_t maxBodyBytes = kDefaultMaxBodyBytes;  // must be >= 4096
  std::size_t maxInFlightPerConnection = 64;
  std::size_t maxPendingOutputBytes = 8u * 1024u * 1024u;
  // Time given to already queued/running jobs at shutdown; after this queued
  // jobs are rejected and their onDiscard path sends UNAVAILABLE. Running C++
  // functions are joined and cannot be forcibly interrupted.
  std::chrono::milliseconds shutdownDrainTimeout{2000};
  // Time allowed for the network loop to flush replies after executor drain.
  std::chrono::milliseconds shutdownNetworkGrace{1000};
  // Print each decoded request ID and route to stdout (for the live demo).
  bool logRequests = false;
};

struct ServerStats {
  std::uint64_t connectionsAccepted = 0;
  std::uint64_t activeConnections = 0;
  std::uint64_t requestsReceived = 0;
  std::uint64_t responsesSent = 0;
  std::uint64_t invalidEnvelopes = 0;
  std::uint64_t unknownServices = 0;
  std::uint64_t unknownMethods = 0;
  std::uint64_t overloadRejects = 0;          // business queue full
  std::uint64_t connectionLimitRejects = 0;  // per-connection in-flight cap
  std::uint64_t outputPressureRejects = 0;   // send-buffer high-water mark
  std::uint64_t expiredBeforeRun = 0;        // server-side budget exhausted
  std::uint64_t pingsReceived = 0;
  std::uint64_t pongsSent = 0;
  std::uint64_t protocolErrors = 0;
  std::uint64_t discardedAtShutdown = 0;
  std::uint64_t stoppingRejects = 0;
  std::size_t executorQueueDepth = 0;
  std::size_t executorInFlight = 0;
};

// Single listening endpoint, typed routing, Muduo I/O loop and bounded
// business executor. Start() freezes the supplied ServiceRegistry.
class RpcServer {
 public:
  RpcServer(ServerOptions options, ServiceRegistry& registry);
  ~RpcServer();

  RpcServer(const RpcServer&) = delete;
  RpcServer& operator=(const RpcServer&) = delete;

  // Starts the I/O thread, binds/listens and returns once the listener is
  // active. On failure returns false and sets *error when non-null.
  bool start(std::string* error = nullptr);

  // Stops accepting new business jobs, drains or explicitly rejects queued
  // jobs, flushes replies while the network loop is alive, then closes
  // connections and joins every thread. Idempotent. Do not call from a
  // handler or another I/O callback (it joins that thread).
  void stop();

  bool isRunning() const;
  std::uint16_t port() const;
  const ServerOptions& options() const;
  ServerStats stats() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace minirpc
