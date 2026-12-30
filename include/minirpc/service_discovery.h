#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

namespace minirpc {

struct Instance {
  std::string id;        // stable identity used by smooth-WRR bookkeeping
  std::string host;      // IPv4 address or resolvable hostname
  std::uint16_t port = 0;
  std::uint32_t weight = 1;

  std::string endpoint() const {
    return host + ":" + std::to_string(static_cast<unsigned>(port));
  }
};

enum class LoadBalancePolicy {
  kRoundRobin,
  kRandom,
  kSmoothWeightedRoundRobin,
};

const char* LoadBalancePolicyName(LoadBalancePolicy policy);

// Throws std::invalid_argument for empty host/id, port 0, zero/oversized
// weights, duplicate ids/endpoints, or a weight sum that could overflow.
void ValidateInstances(const std::string& service,
                       const std::vector<Instance>& instances);

// Thread-safe in-memory service discovery. An update replaces a complete
// snapshot; empty instance lists are legal and selection fails quickly.
class StaticDiscovery {
 public:
  void update(const std::string& service, std::vector<Instance> instances);
  bool remove(const std::string& service);

  // Returns false when the service name was never registered. On true,
  // `instances` is replaced by a snapshot (possibly empty).
  bool get(const std::string& service,
           std::vector<Instance>* instances) const;
  std::vector<std::string> serviceNames() const;

 private:
  mutable std::mutex mutex_;
  std::unordered_map<std::string, std::vector<Instance>> services_;
};

// Per-service load-balancing state. All methods are thread-safe. Selections
// are deterministic for a fixed seed and a fixed instance list.
class LoadBalancer {
 public:
  explicit LoadBalancer(
      LoadBalancePolicy policy = LoadBalancePolicy::kRoundRobin,
      std::uint64_t random_seed = 0x4d696e6952504331ULL);

  // Returns nullopt only for an empty list. Invalid weights/instances throw.
  std::optional<Instance> select(
      const std::string& service,
      const std::vector<Instance>& instances);

  void reset(const std::string& service);
  LoadBalancePolicy policy() const { return policy_; }

 private:
  struct SmoothState {
    std::unordered_map<std::string, std::int64_t> current;
  };

  LoadBalancePolicy policy_;
  std::mutex mutex_;
  std::mt19937_64 random_;
  std::unordered_map<std::string, std::uint64_t> round_robin_cursor_;
  std::unordered_map<std::string, SmoothState> smooth_;
};

}  // namespace minirpc
