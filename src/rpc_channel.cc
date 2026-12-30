#include "minirpc/rpc_channel.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <limits>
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
#include <muduo/net/TcpClient.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TimerId.h>

#include "minirpc/envelope.h"

namespace minirpc {
namespace {

double Seconds(std::chrono::milliseconds value) {
  return std::chrono::duration<double>(value).count();
}

RpcOutcome FailureOutcome(RpcError error, std::uint64_t request_id = 0,
                          std::uint64_t generation = 0) {
  RpcOutcome outcome;
  outcome.error = std::move(error);
  outcome.requestId = request_id;
  outcome.connectionGeneration = generation;
  return outcome;
}

}  // namespace

struct RpcChannel::Impl {
  using TcpConnectionPtr = muduo::net::TcpConnectionPtr;

  struct Pending {
    Completion completion;
    std::chrono::steady_clock::time_point deadline;
    muduo::net::TimerId timer;
    bool hasTimer = false;
    std::uint64_t generation = 0;
    std::uint64_t requestId = 0;
    std::int64_t timeoutMs = 0;
  };

  Impl(std::string host, std::uint16_t port, ClientOptions options)
      : host_(std::move(host)),
        port_(port),
        options_(options),
        endpoint_(host_ + ":" + std::to_string(static_cast<unsigned>(port_))),
        decoder_(options_.maxBodyBytes) {
    if (options_.maxPendingRequests == 0) {
      throw std::invalid_argument("maxPendingRequests must be at least 1");
    }
    if (options_.maxBodyBytes == 0) {
      throw std::invalid_argument("maxBodyBytes must be at least 1");
    }
    if (options_.heartbeatInterval.count() < 0 ||
        options_.heartbeatTimeout.count() < 0) {
      throw std::invalid_argument("heartbeat durations must not be negative");
    }
    if (options_.heartbeatInterval.count() > 0 &&
        options_.heartbeatTimeout.count() <= 0) {
      throw std::invalid_argument(
          "heartbeatTimeout must be positive when heartbeats are enabled");
    }
  }

  ~Impl() { Close(); }

  void Start() {
    std::lock_guard<std::mutex> lock(lifecycleMutex_);
    if (started_ || closingFlag_.load()) return;

    // Hostname resolution can block, so do it before creating the I/O thread.
    muduo::net::InetAddress resolved;
    if (!muduo::net::InetAddress::resolve(host_, &resolved)) {
      startFailed_.store(true);
      closingFlag_.store(true);
      {
        std::lock_guard<std::mutex> waitLock(waitMutex_);
        waitCv_.notify_all();
      }
      return;
    }
    // InetAddress::resolve fills only the address (the port stays zero), so
    // rebuild the endpoint with the configured port before handing it to
    // TcpClient. The log's "127.0.0.1:0" was the first smoke-test failure.
    resolvedAddress_ = muduo::net::InetAddress(resolved.toIp(), port_);
    started_ = true;

    std::promise<muduo::net::EventLoop*> ready;
    std::future<muduo::net::EventLoop*> future = ready.get_future();
    loopThread_ = std::thread(
        [](std::promise<muduo::net::EventLoop*> promise) {
          muduo::net::EventLoop loop;
          promise.set_value(&loop);
          loop.loop();
        },
        std::move(ready));
    muduo::net::EventLoop* loop = future.get();
    loop_ = loop;
    loop_->runInLoop([this] { StartInLoop(); });
  }

  bool WaitForConnected(std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(waitMutex_);
    const bool ready = waitCv_.wait_for(
        lock, std::max(timeout, std::chrono::milliseconds(0)),
        [this] { return connectedFlag_.load() || closingFlag_.load(); });
    return ready && connectedFlag_.load();
  }

  bool IsConnected() const { return connectedFlag_.load(); }

  void Submit(const std::string& service, const std::string& method,
              std::string request_payload, CallOptions options,
              Completion completion) {
    if (!completion) return;
    if (options.timeout.count() < 0) {
      completion(FailureOutcome(RpcError::Local(
          RPC_INVALID_ARGUMENT, "CallOptions.timeout must not be negative")));
      return;
    }
    if (startFailed_.load()) {
      completion(FailureOutcome(RpcError::Local(
          RPC_NOT_CONNECTED, "endpoint host could not be resolved: " + host_)));
      return;
    }

    RpcError early;
    bool queued = false;
    std::uint64_t request_id = 0;
    const auto deadline =
        options.timeout.count() > 0
            ? std::chrono::steady_clock::now() + options.timeout
            : std::chrono::steady_clock::time_point::max();

    {
      std::lock_guard<std::mutex> lock(lifecycleMutex_);
      if (closingFlag_.load()) {
        early = RpcError::Local(RPC_CLOSED, "RpcChannel is closed");
      } else if (!started_ || loop_ == nullptr) {
        early = RpcError::Local(RPC_NOT_CONNECTED,
                                "RpcChannel has not been started");
      } else {
        do {
          request_id = nextRequestId_.fetch_add(1);
        } while (request_id == 0);
        loop_->queueInLoop(
            [this, request_id, service, method,
             payload = std::move(request_payload), options, deadline,
             completion = std::move(completion)]() mutable {
              SubmitInLoop(request_id, service, method, std::move(payload),
                           options, deadline, std::move(completion));
            });
        queued = true;
      }
    }
    if (!queued) completion(FailureOutcome(early));
  }

  void Close() {
    std::lock_guard<std::mutex> closeLock(closeMutex_);

    muduo::net::EventLoop* loop = nullptr;
    {
      std::lock_guard<std::mutex> lock(lifecycleMutex_);
      if (!started_) {
        closingFlag_.store(true);
        std::lock_guard<std::mutex> waitLock(waitMutex_);
        waitCv_.notify_all();
        return;
      }
      if (!closingFlag_.exchange(true)) {
        loop = loop_;
      }
    }
    {
      std::lock_guard<std::mutex> waitLock(waitMutex_);
      waitCv_.notify_all();
    }

    if (loop != nullptr) {
      loop->runInLoop([this] { CloseInLoop(); });
    }
    if (loopThread_.joinable()) loopThread_.join();
    {
      std::lock_guard<std::mutex> lock(lifecycleMutex_);
      started_ = false;
      loop_ = nullptr;
    }
  }

  ClientStats Stats() const {
    ClientStats result;
    result.connectionGeneration = generation_.load();
    result.connectCalls = connectCalls_.load();
    result.connectionsEstablished = connectionsEstablished_.load();
    result.disconnects = disconnects_.load();
    result.reconnects = reconnects_.load();
    result.requestsSent = requestsSent_.load();
    result.responsesMatched = responsesMatched_.load();
    result.timeouts = timeouts_.load();
    result.lateResponses = lateResponses_.load();
    result.pendingRejected = pendingRejected_.load();
    result.protocolErrors = protocolErrors_.load();
    result.heartbeatsSent = heartbeatsSent_.load();
    result.pongsReceived = pongsReceived_.load();
    result.heartbeatTimeouts = heartbeatTimeouts_.load();
    result.pending = pendingCount_.load();
    result.connected = connectedFlag_.load();
    return result;
  }

  // ---- I/O thread only below this line ----

  void StartInLoop() {
    if (closingFlag_.load()) return;
    tcpClient_.reset(new muduo::net::TcpClient(loop_, resolvedAddress_,
                                               "RpcChannel-" + endpoint_));
    if (options_.autoReconnect) tcpClient_->enableRetry();
    tcpClient_->setConnectionCallback([this](const TcpConnectionPtr& conn) {
      OnConnection(conn);
    });
    tcpClient_->setMessageCallback(
        [this](const TcpConnectionPtr& conn, muduo::net::Buffer* buffer,
               muduo::Timestamp) { OnMessage(conn, buffer); });
    connectCalls_.fetch_add(1);
    tcpClient_->connect();
  }

  void NotifyWaiters() {
    std::lock_guard<std::mutex> lock(waitMutex_);
    waitCv_.notify_all();
  }

  void OnConnection(const TcpConnectionPtr& conn) {
    if (closingFlag_.load()) {
      if (conn->connected()) conn->forceClose();
      return;
    }

    if (conn->connected()) {
      if (currentConn_ && currentConn_ != conn) {
        // A stale connection must never replace the active one.
        conn->forceClose();
        return;
      }
      currentConn_ = conn;
      connected_ = true;
      ++currentGeneration_;
      generation_.store(currentGeneration_);
      const std::uint64_t established =
          connectionsEstablished_.fetch_add(1) + 1;
      if (established > 1) reconnects_.fetch_add(1);
      connectedFlag_.store(true);
      StartHeartbeat();
      NotifyWaiters();
      return;
    }

    if (!currentConn_ || currentConn_ != conn) {
      // Late close callback of an older connection: it cannot touch the new
      // connection or its pending table.
      return;
    }
    currentConn_.reset();
    connected_ = false;
    connectedFlag_.store(false);
    StopHeartbeat();
    const RpcStatusCode code =
        closingFlag_.load() ? RPC_CLOSED : RPC_DISCONNECTED;
    FailAllPending(code, code == RPC_CLOSED ? "RpcChannel closed"
                                             : "connection lost");
    disconnects_.fetch_add(1);
    NotifyWaiters();
    // TcpClient was created with enableRetry(): Connector reconnects with its
    // bounded 500 ms..30 s exponential backoff. No pending call is replayed.
  }

  void OnMessage(const TcpConnectionPtr& conn, muduo::net::Buffer* buffer) {
    if (closingFlag_.load() || !connected_ || !currentConn_ ||
        currentConn_ != conn) {
      buffer->retrieveAll();
      return;
    }

    for (;;) {
      FrameHeader header;
      std::string body;
      std::string error;
      const FrameDecodeStatus status =
          decoder_.next(buffer, &header, &body, &error);
      if (status == FrameDecodeStatus::kNeedMore) break;
      if (status == FrameDecodeStatus::kProtocolError) {
        protocolErrors_.fetch_add(1);
        FailAllPending(RPC_PROTOCOL_ERROR, "protocol error: " + error);
        if (currentConn_) currentConn_->forceClose();
        break;
      }

      std::string fatal;
      if (!HandleFrame(header, body, &fatal)) {
        protocolErrors_.fetch_add(1);
        FailAllPending(RPC_PROTOCOL_ERROR, "protocol error: " + fatal);
        if (currentConn_) currentConn_->forceClose();
        break;
      }
    }
  }

  bool HandleFrame(const FrameHeader& header, const std::string& body,
                   std::string* fatal) {
    switch (header.type) {
      case FrameType::kPong: {
        if (heartbeatOutstanding_ && header.requestId == heartbeatId_) {
          heartbeatOutstanding_ = false;
          if (hasHeartbeatDeadline_) {
            loop_->cancel(heartbeatDeadline_);
            hasHeartbeatDeadline_ = false;
          }
          pongsReceived_.fetch_add(1);
        }
        return true;
      }
      case FrameType::kResponse: {
        ResponseEnvelope envelope;
        std::string error;
        if (!DecodeResponseEnvelope(body, &envelope, &error)) {
          if (fatal) *fatal = error + " for request " +
                              std::to_string(header.requestId);
          return false;
        }
        const auto it = pending_.find(header.requestId);
        if (it == pending_.end()) {
          // Late, duplicated or unsolicited response. It can never complete a
          // promise because its pending entry has already been erased.
          lateResponses_.fetch_add(1);
          return true;
        }
        Pending pending = std::move(it->second);
        pending_.erase(it);
        pendingCount_.fetch_sub(1);
        if (pending.hasTimer) loop_->cancel(pending.timer);
        responsesMatched_.fetch_add(1);
        if (envelope.code() == RPC_OK) {
          if (pending.completion) {
            RpcOutcome outcome;
            outcome.error = RpcError::Ok();
            outcome.payload = envelope.payload();
            outcome.requestId = header.requestId;
            outcome.connectionGeneration = pending.generation;
            pending.completion(std::move(outcome));
          }
        } else {
          if (pending.completion) {
            pending.completion(FailureOutcome(
                RpcError::Remote(envelope.code(), envelope.message()),
                header.requestId, pending.generation));
          }
        }
        return true;
      }
      case FrameType::kRequest:
      case FrameType::kPing:
      default:
        if (fatal) {
          *fatal = std::string("unexpected ") +
                   FrameTypeName(static_cast<std::uint8_t>(header.type)) +
                   " frame on a client channel";
        }
        return false;
    }
  }

  void SubmitInLoop(std::uint64_t request_id, const std::string& service,
                    const std::string& method, std::string payload,
                    CallOptions options,
                    std::chrono::steady_clock::time_point deadline,
                    Completion completion) {
    if (closingFlag_.load()) {
      completion(FailureOutcome(
          RpcError::Local(RPC_CLOSED, "RpcChannel closed before send"),
          request_id));
      return;
    }
    if (!connected_ || !currentConn_) {
      completion(FailureOutcome(
          RpcError::Local(RPC_NOT_CONNECTED,
                          "RpcChannel is not connected; call is not queued"),
          request_id));
      return;
    }
    if (pending_.size() >= options_.maxPendingRequests) {
      pendingRejected_.fetch_add(1);
      completion(FailureOutcome(
          RpcError::Local(RPC_RESOURCE_EXHAUSTED,
                          "RpcChannel pending request limit reached"),
          request_id, currentGeneration_));
      return;
    }

    const bool has_timeout = options.timeout.count() > 0;
    const auto now = std::chrono::steady_clock::now();
    if (has_timeout && now >= deadline) {
      timeouts_.fetch_add(1);
      completion(FailureOutcome(
          RpcError::Local(RPC_DEADLINE_EXCEEDED,
                          "local deadline elapsed before request was sent"),
          request_id, currentGeneration_));
      return;
    }

    RequestEnvelope envelope;
    envelope.set_service(service);
    envelope.set_method(method);
    envelope.mutable_payload()->swap(payload);
    if (has_timeout) {
      auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)
              .count();
      if (remaining < 1) remaining = 1;
      remaining = std::min<std::int64_t>(
          remaining, std::numeric_limits<std::uint32_t>::max());
      envelope.set_timeout_ms(static_cast<std::uint32_t>(remaining));
    }

    std::string body;
    std::string error;
    if (!EncodeRequestEnvelope(envelope, &body, &error)) {
      completion(FailureOutcome(
          RpcError::Local(RPC_INVALID_ARGUMENT, "invalid request: " + error),
          request_id, currentGeneration_));
      return;
    }
    if (body.size() > options_.maxBodyBytes) {
      completion(FailureOutcome(
          RpcError::Local(RPC_INVALID_ARGUMENT,
                          "encoded request exceeds maxBodyBytes"),
          request_id, currentGeneration_));
      return;
    }

    FrameHeader header;
    header.type = FrameType::kRequest;
    header.requestId = request_id;
    std::string frame = EncodeFrame(header, body);

    if (pending_.find(request_id) != pending_.end()) {
      if (completion) {
        completion(FailureOutcome(
            RpcError::Local(RPC_INTERNAL, "request id collision"), request_id,
            currentGeneration_));
      }
      return;
    }
    Pending pending;
    pending.completion = std::move(completion);
    pending.deadline = deadline;
    pending.generation = currentGeneration_;
    pending.requestId = request_id;
    pending.timeoutMs = options.timeout.count();
    const auto inserted = pending_.emplace(request_id, std::move(pending));
    pendingCount_.fetch_add(1);
    requestsSent_.fetch_add(1);

    if (has_timeout) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      if (remaining <= std::chrono::steady_clock::duration::zero()) {
        OnTimeout(request_id);
        return;
      }
      inserted.first->second.timer = loop_->runAfter(
          std::chrono::duration<double>(remaining).count(),
          [this, request_id] { OnTimeout(request_id); });
      inserted.first->second.hasTimer = true;
    }
    currentConn_->send(frame);
  }

  void OnTimeout(std::uint64_t request_id) {
    const auto it = pending_.find(request_id);
    if (it == pending_.end()) return;
    Pending pending = std::move(it->second);
    pending_.erase(it);
    pendingCount_.fetch_sub(1);
    timeouts_.fetch_add(1);
    if (pending.completion) {
      pending.completion(FailureOutcome(
          RpcError::Local(RPC_DEADLINE_EXCEEDED,
                          "local deadline exceeded after " +
                              std::to_string(pending.timeoutMs) + " ms"),
          pending.requestId, pending.generation));
    }
  }

  void FailAllPending(RpcStatusCode code, const std::string& message) {
    if (pending_.empty()) return;
    std::vector<Pending> failed;
    failed.reserve(pending_.size());
    for (auto& entry : pending_) {
      if (entry.second.hasTimer) loop_->cancel(entry.second.timer);
      failed.push_back(std::move(entry.second));
    }
    pending_.clear();
    pendingCount_.fetch_sub(failed.size());
    for (auto& pending : failed) {
      if (pending.completion) {
        pending.completion(FailureOutcome(
            RpcError::Local(code, message), pending.requestId,
            pending.generation));
      }
    }
  }

  void StartHeartbeat() {
    StopHeartbeat();
    if (options_.heartbeatInterval.count() <= 0) return;
    hasHeartbeatDeadline_ = false;
    hasHeartbeatTimer_ = true;
    heartbeatTimer_ = loop_->runEvery(Seconds(options_.heartbeatInterval),
                                      [this] { SendHeartbeat(); });
  }

  void StopHeartbeat() {
    if (hasHeartbeatTimer_) {
      loop_->cancel(heartbeatTimer_);
      hasHeartbeatTimer_ = false;
    }
    if (hasHeartbeatDeadline_) {
      loop_->cancel(heartbeatDeadline_);
      hasHeartbeatDeadline_ = false;
    }
    heartbeatOutstanding_ = false;
    heartbeatId_ = 0;
  }

  void SendHeartbeat() {
    if (closingFlag_.load() || !connected_ || !currentConn_ ||
        heartbeatOutstanding_) {
      return;
    }
    std::uint64_t id = 0;
    do {
      id = nextRequestId_.fetch_add(1);
    } while (id == 0);
    heartbeatId_ = id;
    heartbeatOutstanding_ = true;
    heartbeatsSent_.fetch_add(1);
    FrameHeader header;
    header.type = FrameType::kPing;
    header.requestId = id;
    hasHeartbeatDeadline_ = true;
    heartbeatDeadline_ = loop_->runAfter(
        Seconds(options_.heartbeatTimeout),
        [this, id] { OnHeartbeatTimeout(id); });
    currentConn_->send(EncodeFrame(header, std::string()));
  }

  void OnHeartbeatTimeout(std::uint64_t id) {
    hasHeartbeatDeadline_ = false;
    if (closingFlag_.load() || !connected_) return;
    if (heartbeatOutstanding_ && heartbeatId_ == id) {
      heartbeatOutstanding_ = false;
      heartbeatTimeouts_.fetch_add(1);
      // A live-but-idle TCP connection does not prove the peer is healthy.
      // Force a close; TcpClient will establish a fresh connection.
      if (currentConn_) currentConn_->forceClose();
    }
  }

  void CloseInLoop() {
    StopHeartbeat();
    if (tcpClient_) tcpClient_->stop();
    if (currentConn_) currentConn_->forceClose();
    currentConn_.reset();
    connected_ = false;
    connectedFlag_.store(false);
    StopHeartbeat();
    FailAllPending(RPC_CLOSED, "RpcChannel closed");
    // TcpClient owns the Connector; release it on its loop thread. This also
    // cancels pending connector operations via TcpClient::stop().
    auto old_client = std::move(tcpClient_);
    old_client.reset();
    loop_->runAfter(0.0, [this] { loop_->quit(); });
  }

  // Immutable configuration and endpoint identity.
  std::string host_;
  std::uint16_t port_ = 0;
  ClientOptions options_;
  std::string endpoint_;

  // Shared between API threads and the I/O thread.
  mutable std::mutex lifecycleMutex_;
  bool started_ = false;
  std::atomic<bool> closingFlag_{false};
  std::atomic<bool> startFailed_{false};
  muduo::net::EventLoop* loop_ = nullptr;
  std::thread loopThread_;

  std::mutex closeMutex_;
  std::mutex waitMutex_;
  std::condition_variable waitCv_;
  std::atomic<bool> connectedFlag_{false};
  std::atomic<std::uint64_t> generation_{0};
  std::atomic<std::uint64_t> nextRequestId_{1};
  std::atomic<std::size_t> pendingCount_{0};

  std::atomic<std::uint64_t> connectCalls_{0};
  std::atomic<std::uint64_t> connectionsEstablished_{0};
  std::atomic<std::uint64_t> disconnects_{0};
  std::atomic<std::uint64_t> reconnects_{0};
  std::atomic<std::uint64_t> requestsSent_{0};
  std::atomic<std::uint64_t> responsesMatched_{0};
  std::atomic<std::uint64_t> timeouts_{0};
  std::atomic<std::uint64_t> lateResponses_{0};
  std::atomic<std::uint64_t> pendingRejected_{0};
  std::atomic<std::uint64_t> protocolErrors_{0};
  std::atomic<std::uint64_t> heartbeatsSent_{0};
  std::atomic<std::uint64_t> pongsReceived_{0};
  std::atomic<std::uint64_t> heartbeatTimeouts_{0};

  // Constructed before the I/O thread and immutable afterwards.
  muduo::net::InetAddress resolvedAddress_{0, true, false};
  FrameDecoder decoder_;

  // Only accessed on the channel's EventLoop thread after Start().
  std::shared_ptr<muduo::net::TcpClient> tcpClient_;
  TcpConnectionPtr currentConn_;
  bool connected_ = false;
  std::uint64_t currentGeneration_ = 0;
  std::unordered_map<std::uint64_t, Pending> pending_;

  muduo::net::TimerId heartbeatTimer_;
  muduo::net::TimerId heartbeatDeadline_;
  bool hasHeartbeatTimer_ = false;
  bool hasHeartbeatDeadline_ = false;
  bool heartbeatOutstanding_ = false;
  std::uint64_t heartbeatId_ = 0;
};

RpcChannel::RpcChannel(std::string host, std::uint16_t port,
                       ClientOptions options)
    : impl_(new Impl(std::move(host), port, options)) {}

RpcChannel::~RpcChannel() { impl_->Close(); }

void RpcChannel::start() { impl_->Start(); }

bool RpcChannel::waitForConnected(std::chrono::milliseconds timeout) {
  return impl_->WaitForConnected(timeout);
}

bool RpcChannel::isConnected() const { return impl_->IsConnected(); }

void RpcChannel::submit(const std::string& service, const std::string& method,
                        std::string request_payload, CallOptions options,
                        Completion completion) {
  impl_->Submit(service, method, std::move(request_payload), options,
                std::move(completion));
}

void RpcChannel::close() { impl_->Close(); }

ClientStats RpcChannel::stats() const { return impl_->Stats(); }

const std::string& RpcChannel::endpoint() const { return impl_->endpoint_; }

const ClientOptions& RpcChannel::options() const { return impl_->options_; }

}  // namespace minirpc
