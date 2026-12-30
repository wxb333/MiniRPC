#pragma once

#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "minirpc/rpc_channel.h"
#include "minirpc/service_discovery.h"
#include "minirpc/status.h"

namespace minirpc {

struct RpcClientOptions {
  ClientOptions channel;
  LoadBalancePolicy loadBalance = LoadBalancePolicy::kRoundRobin;
  std::uint64_t randomSeed = 0x4d696e6952504331ULL;
};

struct ChannelSnapshot {
  std::string endpoint;
  ClientStats stats;
};

// Static-discovery client. It first selects an Instance using the configured
// policy, then reuses the RpcChannel (and its single TCP connection) keyed by
// that instance's endpoint.
class RpcClient {
 public:
  explicit RpcClient(RpcClientOptions options = RpcClientOptions());
  ~RpcClient();

  RpcClient(const RpcClient&) = delete;
  RpcClient& operator=(const RpcClient&) = delete;

  // Both replace the snapshot for `service`. Invalid weights/addresses throw
  // std::invalid_argument; an empty list is accepted and makes calls fail fast.
  void addService(const std::string& service, std::vector<Instance> instances);
  void updateService(const std::string& service,
                     std::vector<Instance> instances);
  bool removeService(const std::string& service);

  // Starts channels for all currently registered instances and waits until
  // each one has connected or the timeout expires. Useful before a latency
  // measurement; calls are never silently queued while disconnected.
  bool connectAll(std::chrono::milliseconds timeout);

  template <typename Request, typename Reply>
  std::future<RpcResult<Reply>> CallAsync(const std::string& service,
                                          const std::string& method,
                                          const Request& request,
                                          CallOptions options = {}) {
    auto promise = std::make_shared<std::promise<RpcResult<Reply>>>();
    std::future<RpcResult<Reply>> future = promise->get_future();
    std::string request_payload;
    if (!request.SerializeToString(&request_payload)) {
      promise->set_value(RpcResult<Reply>::Failure(
          RpcError::Local(RPC_INTERNAL, "failed to serialize request protobuf")));
      return future;
    }
    const auto started = std::chrono::steady_clock::now();
    auto completion = [promise, started](RpcOutcome outcome) mutable {
      RpcCallInfo info;
      info.requestId = outcome.requestId;
      info.connectionGeneration = outcome.connectionGeneration;
      info.targetEndpoint = std::move(outcome.targetEndpoint);
      info.elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - started);
      if (!outcome.error.ok()) {
        promise->set_value(
            RpcResult<Reply>::Failure(outcome.error, std::move(info)));
        return;
      }
      Reply reply;
      if (!reply.ParseFromString(outcome.payload)) {
        promise->set_value(RpcResult<Reply>::Failure(RpcError::Local(
            RPC_PROTOCOL_ERROR, "failed to parse reply protobuf"),
            std::move(info)));
        return;
      }
      promise->set_value(
          RpcResult<Reply>::Success(std::move(reply), std::move(info)));
    };
    SubmitRaw(service, method, std::move(request_payload), options,
              std::move(completion));
    return future;
  }

  // Fails pending calls with RPC_CLOSED, stops reconnecting and joins every
  // channel I/O thread. Idempotent.
  void close();

  ClientStats stats() const;
  std::vector<ChannelSnapshot> channelSnapshots() const;
  const StaticDiscovery& discovery() const;

 private:
  void SubmitRaw(const std::string& service, const std::string& method,
                 std::string request_payload, CallOptions options,
                 RpcChannel::Completion completion);

  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace minirpc
