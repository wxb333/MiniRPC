#include "minirpc/rpc_client.h"

#include <algorithm>
#include <chrono>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace minirpc {

struct RpcClient::Impl {
  explicit Impl(RpcClientOptions options)
      : options_(options), balancer_(options.loadBalance, options.randomSeed) {}

  ~Impl() { Close(); }

  void UpdateService(const std::string& service,
                     std::vector<Instance> instances) {
    discovery_.update(service, std::move(instances));
    balancer_.reset(service);
  }

  std::shared_ptr<RpcChannel> GetOrCreateChannel(const Instance& instance) {
    const std::string endpoint = instance.endpoint();
    std::lock_guard<std::mutex> lock(mutex_);
    if (closing_) return nullptr;
    auto it = channels_.find(endpoint);
    if (it != channels_.end()) return it->second;
    auto channel = std::make_shared<RpcChannel>(
        instance.host, instance.port, options_.channel);
    channel->start();
    channels_.emplace(endpoint, channel);
    return channel;
  }

  void SubmitRaw(const std::string& service, const std::string& method,
                 std::string request_payload, CallOptions options,
                 RpcChannel::Completion completion) {
    std::vector<Instance> instances;
    if (!discovery_.get(service, &instances)) {
      RpcOutcome outcome;
      outcome.error = RpcError::Local(
          RPC_UNKNOWN_SERVICE, "no discovery entry for service " + service);
      completion(std::move(outcome));
      return;
    }
    const std::optional<Instance> selected =
        balancer_.select(service, instances);
    if (!selected) {
      RpcOutcome outcome;
      outcome.error = RpcError::Local(
          RPC_UNAVAILABLE, "no available instances for service " + service);
      completion(std::move(outcome));
      return;
    }
    auto channel = GetOrCreateChannel(*selected);
    if (!channel) {
      RpcOutcome outcome;
      outcome.error = RpcError::Local(RPC_CLOSED, "RpcClient is closed");
      completion(std::move(outcome));
      return;
    }
    const std::string target = channel->endpoint();
    channel->submit(
        service, method, std::move(request_payload), options,
        [target, completion = std::move(completion)](
            RpcOutcome outcome) mutable {
          outcome.targetEndpoint = target;
          completion(std::move(outcome));
        });
  }

  bool ConnectAll(std::chrono::milliseconds timeout) {
    struct Target {
      std::string service;
      std::vector<Instance> instances;
    };
    std::vector<Target> targets;
    for (const std::string& service : discovery_.serviceNames()) {
      Target target;
      target.service = service;
      discovery_.get(service, &target.instances);
      targets.push_back(std::move(target));
    }

    std::vector<std::shared_ptr<RpcChannel>> channels;
    for (const auto& target : targets) {
      for (const auto& instance : target.instances) {
        auto channel = GetOrCreateChannel(instance);
        if (!channel) return false;
        channels.push_back(std::move(channel));
      }
    }

    const auto deadline =
        std::chrono::steady_clock::now() + std::max(timeout, std::chrono::milliseconds(0));
    bool all_connected = true;
    for (const auto& channel : channels) {
      const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
          deadline - std::chrono::steady_clock::now());
      if (remaining <= std::chrono::milliseconds(0) ||
          !channel->waitForConnected(remaining)) {
        all_connected = false;
      }
    }
    return all_connected;
  }

  void Close() {
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (closing_) return;
      closing_ = true;
      channels.reserve(channels_.size());
      for (auto& entry : channels_) channels.push_back(std::move(entry.second));
      channels_.clear();
    }
    for (auto& channel : channels) channel->close();
  }

  ClientStats Stats() const {
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      channels.reserve(channels_.size());
      for (const auto& entry : channels_) channels.push_back(entry.second);
    }
    ClientStats aggregate;
    for (const auto& channel : channels) {
      const ClientStats value = channel->stats();
      aggregate.connectionGeneration =
          std::max(aggregate.connectionGeneration, value.connectionGeneration);
      aggregate.connectCalls += value.connectCalls;
      aggregate.connectionsEstablished += value.connectionsEstablished;
      aggregate.disconnects += value.disconnects;
      aggregate.reconnects += value.reconnects;
      aggregate.requestsSent += value.requestsSent;
      aggregate.responsesMatched += value.responsesMatched;
      aggregate.timeouts += value.timeouts;
      aggregate.lateResponses += value.lateResponses;
      aggregate.pendingRejected += value.pendingRejected;
      aggregate.protocolErrors += value.protocolErrors;
      aggregate.heartbeatsSent += value.heartbeatsSent;
      aggregate.pongsReceived += value.pongsReceived;
      aggregate.heartbeatTimeouts += value.heartbeatTimeouts;
      aggregate.pending += value.pending;
      aggregate.connected = aggregate.connected || value.connected;
    }
    return aggregate;
  }

  std::vector<ChannelSnapshot> ChannelSnapshots() const {
    std::vector<std::pair<std::string, std::shared_ptr<RpcChannel>>> channels;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      channels.reserve(channels_.size());
      for (const auto& entry : channels_) {
        channels.emplace_back(entry.first, entry.second);
      }
    }
    std::vector<ChannelSnapshot> snapshots;
    snapshots.reserve(channels.size());
    for (const auto& entry : channels) {
      ChannelSnapshot snapshot;
      snapshot.endpoint = entry.first;
      snapshot.stats = entry.second->stats();
      snapshots.push_back(std::move(snapshot));
    }
    std::sort(snapshots.begin(), snapshots.end(),
              [](const ChannelSnapshot& a, const ChannelSnapshot& b) {
                return a.endpoint < b.endpoint;
              });
    return snapshots;
  }

  RpcClientOptions options_;
  StaticDiscovery discovery_;
  LoadBalancer balancer_;
  mutable std::mutex mutex_;
  bool closing_ = false;
  std::unordered_map<std::string, std::shared_ptr<RpcChannel>> channels_;
};

RpcClient::RpcClient(RpcClientOptions options)
    : impl_(new Impl(std::move(options))) {}

RpcClient::~RpcClient() { impl_->Close(); }

void RpcClient::addService(const std::string& service,
                           std::vector<Instance> instances) {
  impl_->UpdateService(service, std::move(instances));
}

void RpcClient::updateService(const std::string& service,
                              std::vector<Instance> instances) {
  impl_->UpdateService(service, std::move(instances));
}

bool RpcClient::removeService(const std::string& service) {
  return impl_->discovery_.remove(service);
}

bool RpcClient::connectAll(std::chrono::milliseconds timeout) {
  return impl_->ConnectAll(timeout);
}

void RpcClient::close() { impl_->Close(); }

ClientStats RpcClient::stats() const { return impl_->Stats(); }

std::vector<ChannelSnapshot> RpcClient::channelSnapshots() const {
  return impl_->ChannelSnapshots();
}

const StaticDiscovery& RpcClient::discovery() const {
  return impl_->discovery_;
}

void RpcClient::SubmitRaw(const std::string& service,
                          const std::string& method,
                          std::string request_payload, CallOptions options,
                          RpcChannel::Completion completion) {
  impl_->SubmitRaw(service, method, std::move(request_payload), options,
                   std::move(completion));
}

}  // namespace minirpc
