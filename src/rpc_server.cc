#include "minirpc/rpc_server.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <muduo/base/Logging.h>
#include <muduo/net/Buffer.h>
#include <muduo/net/Callbacks.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>

#include "minirpc/envelope.h"
#include "minirpc/service_registry.h"
#include "minirpc/thread_pool.h"

namespace minirpc {
namespace {

bool ProbeBindAvailable(const std::string& address, std::uint16_t port,
                        std::string* error) {
  const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    if (error) *error = std::string("socket failed: ") + std::strerror(errno);
    return false;
  }
  int reuse = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  sockaddr_in addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, address.c_str(), &addr.sin_addr) != 1) {
    if (error) *error = "listenAddress must be an IPv4 literal: " + address;
    ::close(fd);
    return false;
  }
  if (::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
    if (error) {
      *error = "cannot bind " + address + ":" + std::to_string(port) + ": " +
               std::strerror(errno);
    }
    ::close(fd);
    return false;
  }
  ::close(fd);
  return true;
}

}  // namespace

struct RpcServer::Impl {
  using TcpConnectionPtr = muduo::net::TcpConnectionPtr;
  using Clock = std::chrono::steady_clock;

  struct ConnState {
    std::atomic<std::size_t> inFlight{0};
  };

  struct ConnectionEntry {
    TcpConnectionPtr conn;
    std::shared_ptr<ConnState> state;
  };

  Impl(ServerOptions options, ServiceRegistry& registry)
      : options_(std::move(options)),
        registry_(registry),
        decoder_(options_.maxBodyBytes) {
    if (options_.listenAddress.empty()) {
      throw std::invalid_argument("listenAddress must not be empty");
    }
    if (options_.port == 0) {
      throw std::invalid_argument("port must be in [1, 65535]");
    }
    if (options_.workerThreads == 0 || options_.maxQueueSize == 0) {
      throw std::invalid_argument("workerThreads and maxQueueSize must be >= 1");
    }
    if (options_.maxBodyBytes < 4096) {
      throw std::invalid_argument("maxBodyBytes must be >= 4096");
    }
    if (options_.maxInFlightPerConnection == 0 ||
        options_.maxPendingOutputBytes < 1024) {
      throw std::invalid_argument(
          "maxInFlightPerConnection must be >= 1 and maxPendingOutputBytes >= 1024");
    }
  }

  ~Impl() { Stop(); }

  bool Start(std::string* error) {
    std::lock_guard<std::mutex> startLock(startMutex_);
    if (started_.load()) {
      if (error) *error = "RpcServer is already started";
      return false;
    }
    if (options_.port == 0) {
      if (error) *error = "port must not be zero";
      return false;
    }
    std::string bind_error;
    if (!ProbeBindAvailable(options_.listenAddress, options_.port, &bind_error)) {
      if (error) *error = bind_error;
      return false;
    }

    registry_.freeze();
    try {
      executor_.reset(new BoundedThreadPool(options_.workerThreads,
                                            options_.maxQueueSize));
    } catch (const std::exception& ex) {
      if (error) *error = ex.what();
      return false;
    }

    std::promise<muduo::net::EventLoop*> ready;
    std::future<muduo::net::EventLoop*> ready_future = ready.get_future();
    loopThread_ = std::thread(
        [](std::promise<muduo::net::EventLoop*> promise) {
          muduo::net::EventLoop loop;
          promise.set_value(&loop);
          loop.loop();
        },
        std::move(ready));
    loop_ = ready_future.get();

    std::promise<std::string> initialized;
    std::future<std::string> initialized_future = initialized.get_future();
    loop_->runInLoop([this, &initialized] {
      try {
        muduo::net::InetAddress listen_address(options_.listenAddress,
                                               options_.port);
        tcpServer_.reset(new muduo::net::TcpServer(loop_, listen_address,
                                                   options_.name));
        tcpServer_->setConnectionCallback(
            [this](const TcpConnectionPtr& conn) { OnConnection(conn); });
        tcpServer_->setMessageCallback(
            [this](const TcpConnectionPtr& conn, muduo::net::Buffer* buffer,
                   muduo::Timestamp) { OnMessage(conn, buffer); });
        tcpServer_->start();
        initialized.set_value(std::string());
      } catch (const std::exception& ex) {
        tcpServer_.reset();
        initialized.set_value(ex.what());
      } catch (...) {
        tcpServer_.reset();
        initialized.set_value("unknown exception while starting TcpServer");
      }
    });
    const std::string init_error = initialized_future.get();
    if (!init_error.empty()) {
      // Stop the freshly-created loop before reporting failure.
      muduo::net::EventLoop* loop = loop_;
      loop->runInLoop([loop] { loop->quit(); });
      if (loopThread_.joinable()) loopThread_.join();
      loop_ = nullptr;
      executor_.reset();
      if (error) *error = init_error;
      return false;
    }

    stopping_.store(false);
    stopped_.store(false);
    started_.store(true);
    return true;
  }

  void Stop() {
    std::lock_guard<std::mutex> stopLock(stopMutex_);
    if (!started_.load()) {
      stopped_.store(true);
      return;
    }
    stopping_.store(true);

    // From this point no business task is admitted. The executor first lets
    // running jobs finish for a bounded period; queued jobs after the timeout
    // are explicitly rejected through their onDiscard response callback.
    const std::size_t dropped =
        executor_->shutdownFor(options_.shutdownDrainTimeout);
    discardedAtShutdown_.fetch_add(dropped);

    // Keep the network loop running until accepted replies have been handed to
    // TcpConnection::send() and their output buffers have drained.
    std::promise<void> network_drained;
    std::future<void> drained_future = network_drained.get_future();
    muduo::net::EventLoop* loop = loop_;
    loop->runInLoop([this, &network_drained] {
      BeginNetworkDrain(&network_drained);
    });
    drained_future.wait();

    if (loopThread_.joinable()) loopThread_.join();
    loop_ = nullptr;
    activeConnections_.store(0);
    started_.store(false);
    stopped_.store(true);
    std::lock_guard<std::mutex> waitLock(waitMutex_);
    waitCv_.notify_all();
  }

  bool IsRunning() const {
    return started_.load() && !stopping_.load() && !stopped_.load();
  }

  ServerStats Stats() const {
    ServerStats result;
    result.connectionsAccepted = connectionsAccepted_.load();
    result.activeConnections = activeConnections_.load();
    result.requestsReceived = requestsReceived_.load();
    result.responsesSent = responsesSent_.load();
    result.invalidEnvelopes = invalidEnvelopes_.load();
    result.unknownServices = unknownServices_.load();
    result.unknownMethods = unknownMethods_.load();
    result.overloadRejects = overloadRejects_.load();
    result.connectionLimitRejects = connectionLimitRejects_.load();
    result.outputPressureRejects = outputPressureRejects_.load();
    result.expiredBeforeRun = expiredBeforeRun_.load();
    result.pingsReceived = pingsReceived_.load();
    result.pongsSent = pongsSent_.load();
    result.protocolErrors = protocolErrors_.load();
    result.discardedAtShutdown = discardedAtShutdown_.load();
    result.stoppingRejects = stoppingRejects_.load();
    if (executor_) {
      const BoundedThreadPool::Stats executor_stats = executor_->stats();
      result.executorQueueDepth = executor_stats.queueDepth;
      result.executorInFlight = executor_stats.inFlight;
    }
    return result;
  }

  // ---- I/O thread only below this line ----

  void OnConnection(const TcpConnectionPtr& conn) {
    const std::string& name = conn->name();
    if (conn->connected()) {
      ConnectionEntry entry;
      entry.conn = conn;
      entry.state = std::make_shared<ConnState>();
      const bool inserted = connections_.emplace(name, std::move(entry)).second;
      if (inserted) {
        connectionsAccepted_.fetch_add(1);
        activeConnections_.fetch_add(1);
      }
    } else {
      const auto it = connections_.find(name);
      if (it != connections_.end()) {
        connections_.erase(it);
        activeConnections_.fetch_sub(1);
      }
    }
  }

  void OnMessage(const TcpConnectionPtr& conn, muduo::net::Buffer* buffer) {
    for (;;) {
      FrameHeader header;
      std::string body;
      std::string error;
      const FrameDecodeStatus status =
          decoder_.next(buffer, &header, &body, &error);
      if (status == FrameDecodeStatus::kNeedMore) break;
      if (status == FrameDecodeStatus::kProtocolError) {
        ProtocolViolation(conn, error);
        break;
      }
      if (!HandleFrame(conn, header, body)) break;
    }
  }

  void ProtocolViolation(const TcpConnectionPtr& conn,
                         const std::string& reason) {
    protocolErrors_.fetch_add(1);
    LOG_WARN << "MiniRPC protocol error on " << conn->name() << ": " << reason;
    conn->forceClose();
  }

  std::shared_ptr<ConnState> StateFor(const TcpConnectionPtr& conn) const {
    const auto it = connections_.find(conn->name());
    if (it == connections_.end()) return nullptr;
    return it->second.state;
  }

  bool HandleFrame(const TcpConnectionPtr& conn, const FrameHeader& header,
                   const std::string& body) {
    if (header.type == FrameType::kPing) {
      pingsReceived_.fetch_add(1);
      FrameHeader pong;
      pong.type = FrameType::kPong;
      pong.requestId = header.requestId;
      conn->send(EncodeFrame(pong, std::string()));
      pongsSent_.fetch_add(1);
      return true;
    }
    if (header.type != FrameType::kRequest) {
      ProtocolViolation(
          conn,
          std::string("server received unexpected ") +
              FrameTypeName(static_cast<std::uint8_t>(header.type)) + " frame");
      return false;
    }

    requestsReceived_.fetch_add(1);
    RequestEnvelope envelope;
    std::string envelope_error;
    if (!DecodeRequestEnvelope(body, &envelope, &envelope_error)) {
      invalidEnvelopes_.fetch_add(1);
      SendError(conn, header.requestId, RPC_INVALID_ARGUMENT,
                "malformed request envelope: " + envelope_error);
      return true;
    }

    if (stopping_.load()) {
      stoppingRejects_.fetch_add(1);
      SendError(conn, header.requestId, RPC_UNAVAILABLE,
                "server is shutting down");
      return true;
    }

    if (options_.logRequests) {
      std::fprintf(stdout, "RPC_RX request_id=%llu service=%s method=%s\n",
                   static_cast<unsigned long long>(header.requestId),
                   envelope.service().c_str(), envelope.method().c_str());
      std::fflush(stdout);
    }

    const ServiceRegistry::Route* route = nullptr;
    const ServiceRegistry::LookupResult lookup =
        registry_.Lookup(envelope.service(), envelope.method(), &route);
    if (lookup == ServiceRegistry::LookupResult::kUnknownService) {
      unknownServices_.fetch_add(1);
      SendError(conn, header.requestId, RPC_UNKNOWN_SERVICE,
                "unknown service: " + envelope.service());
      return true;
    }
    if (lookup == ServiceRegistry::LookupResult::kUnknownMethod) {
      unknownMethods_.fetch_add(1);
      SendError(conn, header.requestId, RPC_UNKNOWN_METHOD,
                "unknown method: " + envelope.service() + "." +
                    envelope.method());
      return true;
    }

    const std::shared_ptr<ConnState> state = StateFor(conn);
    if (!state) return true;  // connection is already closing

    std::size_t current = state->inFlight.load();
    bool acquired = false;
    while (current < options_.maxInFlightPerConnection) {
      if (state->inFlight.compare_exchange_weak(current, current + 1)) {
        acquired = true;
        break;
      }
    }
    if (!acquired) {
      connectionLimitRejects_.fetch_add(1);
      SendError(conn, header.requestId, RPC_RESOURCE_EXHAUSTED,
                "per-connection in-flight limit reached");
      return true;
    }

    if (conn->outputBuffer()->readableBytes() >
        options_.maxPendingOutputBytes) {
      state->inFlight.fetch_sub(1);
      outputPressureRejects_.fetch_add(1);
      SendError(conn, header.requestId, RPC_RESOURCE_EXHAUSTED,
                "connection send buffer high-water mark reached");
      return true;
    }

    const bool has_deadline = envelope.timeout_ms() > 0;
    const Clock::time_point deadline =
        has_deadline
            ? Clock::now() + std::chrono::milliseconds(envelope.timeout_ms())
            : Clock::time_point::max();
    const std::uint64_t request_id = header.requestId;
    auto work = [this, conn, state, route, envelope = std::move(envelope),
                 request_id, deadline, has_deadline]() mutable {
      std::string reply_payload;
      RpcError error = RpcError::Ok();
      if (has_deadline && Clock::now() >= deadline) {
        expiredBeforeRun_.fetch_add(1);
        error = RpcError::Local(RPC_DEADLINE_EXCEEDED,
                                "server timeout budget exhausted before handler ran");
      } else {
        if (options_.logRequests) {
          std::fprintf(stdout, "RPC_START request_id=%llu\n",
                       static_cast<unsigned long long>(request_id));
          std::fflush(stdout);
        }
        route->invoke(envelope.payload(), &reply_payload, &error);
      }
      const RpcStatusCode code = error.ok() ? RPC_OK : error.code;
      const std::string safe_message =
          error.ok() ? std::string() : error.message;
      std::string frame =
          MakeResponseFrame(request_id, code, safe_message, reply_payload);
      muduo::net::EventLoop* loop = conn->getLoop();
      loop->queueInLoop(
          [this, conn, state, request_id, frame = std::move(frame)]() mutable {
            SendNow(conn, frame);
            state->inFlight.fetch_sub(1);
            outstandingReplies_.fetch_sub(1);
          });
    };

    auto on_discard = [this, conn, state, request_id] {
      std::string frame = MakeResponseFrame(
          request_id, RPC_UNAVAILABLE,
          "server stopped before the accepted task could start", {});
      muduo::net::EventLoop* loop = conn->getLoop();
      loop->queueInLoop([this, conn, state, frame = std::move(frame)]() mutable {
        SendNow(conn, frame);
        state->inFlight.fetch_sub(1);
        outstandingReplies_.fetch_sub(1);
      });
    };

    outstandingReplies_.fetch_add(1);
    const bool submitted = executor_->trySubmit(std::move(work),
                                                std::move(on_discard));
    if (!submitted) {
      outstandingReplies_.fetch_sub(1);
      state->inFlight.fetch_sub(1);
      if (stopping_.load()) {
        stoppingRejects_.fetch_add(1);
        SendError(conn, request_id, RPC_UNAVAILABLE,
                  "server is shutting down");
      } else {
        overloadRejects_.fetch_add(1);
        SendError(conn, request_id, RPC_RESOURCE_EXHAUSTED,
                  "business thread pool queue is full");
      }
    } else if (options_.logRequests) {
      std::fprintf(stdout, "RPC_ACCEPTED request_id=%llu\n",
                   static_cast<unsigned long long>(request_id));
      std::fflush(stdout);
    }
    return true;
  }

  std::string MakeResponseFrame(std::uint64_t request_id,
                                RpcStatusCode code, std::string message,
                                const std::string& payload) const {
    if (code == RPC_OK) {
      ResponseEnvelope envelope;
      envelope.set_code(RPC_OK);
      envelope.set_payload(payload);
      std::string body;
      std::string error;
      if (EncodeResponseEnvelope(envelope, &body, &error) &&
          body.size() <= options_.maxBodyBytes) {
        FrameHeader header;
        header.type = FrameType::kResponse;
        header.requestId = request_id;
        return EncodeFrame(header, body);
      }
      return MakeResponseFrame(
          request_id, RPC_RESOURCE_EXHAUSTED,
          "reply exceeds configured maxBodyBytes or could not be serialized",
          {});
    }

    const std::size_t cap = std::min<std::size_t>(
        kMaxErrorMessageLength,
        options_.maxBodyBytes > 128 ? options_.maxBodyBytes - 128 : 0);
    if (message.size() > cap) {
      if (cap > 3) {
        message.resize(cap - 3);
        message += "...";
      } else {
        message.clear();
      }
    }
    ResponseEnvelope envelope;
    envelope.set_code(IsValidRpcCode(static_cast<int>(code)) &&
                              code != RPC_OK
                          ? code
                          : RPC_INTERNAL);
    envelope.set_message(message);
    std::string body;
    std::string error;
    if (!EncodeResponseEnvelope(envelope, &body, &error)) {
      body.clear();
      ResponseEnvelope fallback;
      fallback.set_code(RPC_INTERNAL);
      fallback.set_message("response encoding failure");
      EncodeResponseEnvelope(fallback, &body, &error);
    }
    FrameHeader header;
    header.type = FrameType::kResponse;
    header.requestId = request_id;
    return EncodeFrame(header, body);
  }

  void SendError(const TcpConnectionPtr& conn, std::uint64_t request_id,
                 RpcStatusCode code, const std::string& message) {
    SendNow(conn, MakeResponseFrame(request_id, code, message, {}));
  }

  void SendNow(const TcpConnectionPtr& conn, const std::string& frame) {
    if (!conn || !conn->connected()) return;
    conn->send(frame);
    responsesSent_.fetch_add(1);
  }

  void BeginNetworkDrain(std::promise<void>* drained) {
    drainPromise_ = drained;
    drainDeadline_ = Clock::now() + options_.shutdownNetworkGrace;
    PollNetworkDrain();
  }

  void PollNetworkDrain() {
    bool idle = outstandingReplies_.load() == 0;
    if (idle) {
      for (const auto& entry : connections_) {
        const TcpConnectionPtr& conn = entry.second.conn;
        if (conn && conn->connected() &&
            conn->outputBuffer()->readableBytes() > 0) {
          idle = false;
          break;
        }
      }
    }

    if (!idle && Clock::now() < drainDeadline_) {
      loop_->runAfter(0.001, [this] { PollNetworkDrain(); });
      return;
    }

    // Destructor of TcpServer must run in this loop thread. It closes all
    // remaining connections and removes the listening socket.
    connections_.clear();
    tcpServer_.reset();
    activeConnections_.store(0);
    std::promise<void>* drained = drainPromise_;
    drainPromise_ = nullptr;
    if (drained) drained->set_value();
    loop_->runAfter(0.0, [this] { loop_->quit(); });
  }

  ServerOptions options_;
  ServiceRegistry& registry_;

  std::mutex startMutex_;
  std::mutex stopMutex_;
  std::mutex waitMutex_;
  std::condition_variable waitCv_;
  std::thread loopThread_;
  muduo::net::EventLoop* loop_ = nullptr;
  std::unique_ptr<muduo::net::TcpServer> tcpServer_;
  std::unique_ptr<BoundedThreadPool> executor_;
  FrameDecoder decoder_;

  std::atomic<bool> started_{false};
  std::atomic<bool> stopping_{false};
  std::atomic<bool> stopped_{false};

  // Only touched in the I/O loop thread.
  std::unordered_map<std::string, ConnectionEntry> connections_;
  std::promise<void>* drainPromise_ = nullptr;
  Clock::time_point drainDeadline_;

  std::atomic<std::size_t> outstandingReplies_{0};
  std::atomic<std::uint64_t> connectionsAccepted_{0};
  std::atomic<std::uint64_t> activeConnections_{0};
  std::atomic<std::uint64_t> requestsReceived_{0};
  std::atomic<std::uint64_t> responsesSent_{0};
  std::atomic<std::uint64_t> invalidEnvelopes_{0};
  std::atomic<std::uint64_t> unknownServices_{0};
  std::atomic<std::uint64_t> unknownMethods_{0};
  std::atomic<std::uint64_t> overloadRejects_{0};
  std::atomic<std::uint64_t> connectionLimitRejects_{0};
  std::atomic<std::uint64_t> outputPressureRejects_{0};
  std::atomic<std::uint64_t> expiredBeforeRun_{0};
  std::atomic<std::uint64_t> pingsReceived_{0};
  std::atomic<std::uint64_t> pongsSent_{0};
  std::atomic<std::uint64_t> protocolErrors_{0};
  std::atomic<std::uint64_t> discardedAtShutdown_{0};
  std::atomic<std::uint64_t> stoppingRejects_{0};
};

RpcServer::RpcServer(ServerOptions options, ServiceRegistry& registry)
    : impl_(new Impl(std::move(options), registry)) {}

RpcServer::~RpcServer() { impl_->Stop(); }

bool RpcServer::start(std::string* error) { return impl_->Start(error); }

void RpcServer::stop() { impl_->Stop(); }

bool RpcServer::isRunning() const { return impl_->IsRunning(); }

std::uint16_t RpcServer::port() const { return impl_->options_.port; }

const ServerOptions& RpcServer::options() const { return impl_->options_; }

ServerStats RpcServer::stats() const { return impl_->Stats(); }

}  // namespace minirpc
