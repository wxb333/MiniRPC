#include "minirpc/service_discovery.h"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <unordered_set>

#include "minirpc/service_registry.h"

namespace minirpc {
namespace {

constexpr std::uint32_t kMaxWeight = 1000000;

}  // namespace

const char* LoadBalancePolicyName(LoadBalancePolicy policy) {
  switch (policy) {
    case LoadBalancePolicy::kRoundRobin: return "round_robin";
    case LoadBalancePolicy::kRandom: return "random";
    case LoadBalancePolicy::kSmoothWeightedRoundRobin:
      return "smooth_weighted_round_robin";
  }
  return "unknown";
}

void ValidateInstances(const std::string& service,
                       const std::vector<Instance>& instances) {
  if (!IsValidRpcMethodName(service)) {
    throw std::invalid_argument("invalid service name for discovery");
  }
  std::unordered_set<std::string> ids;
  std::unordered_set<std::string> endpoints;
  std::uint64_t weight_sum = 0;
  for (const auto& instance : instances) {
    if (instance.id.empty() || instance.id.find('\0') != std::string::npos ||
        instance.id.size() > 128) {
      throw std::invalid_argument("instance id must be 1..128 bytes without NUL");
    }
    if (instance.host.empty() || instance.port == 0) {
      throw std::invalid_argument("instance host must not be empty and port must be non-zero");
    }
    if (instance.weight == 0 || instance.weight > kMaxWeight) {
      throw std::invalid_argument("instance weight must be in [1, 1000000]");
    }
    if (!ids.insert(instance.id).second) {
      throw std::invalid_argument("duplicate instance id: " + instance.id);
    }
    if (!endpoints.insert(instance.endpoint()).second) {
      throw std::invalid_argument("duplicate instance endpoint: " +
                                  instance.endpoint());
    }
    weight_sum += instance.weight;
    if (weight_sum > static_cast<std::uint64_t>(
                         std::numeric_limits<std::int64_t>::max())) {
      throw std::invalid_argument("instance weight sum overflows int64");
    }
  }
}

void StaticDiscovery::update(const std::string& service,
                             std::vector<Instance> instances) {
  ValidateInstances(service, instances);
  std::lock_guard<std::mutex> lock(mutex_);
  services_[service] = std::move(instances);
}

bool StaticDiscovery::remove(const std::string& service) {
  std::lock_guard<std::mutex> lock(mutex_);
  return services_.erase(service) != 0;
}

bool StaticDiscovery::get(const std::string& service,
                          std::vector<Instance>* instances) const {
  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = services_.find(service);
  if (it == services_.end()) {
    if (instances) instances->clear();
    return false;
  }
  if (instances) *instances = it->second;
  return true;
}

std::vector<std::string> StaticDiscovery::serviceNames() const {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<std::string> names;
  names.reserve(services_.size());
  for (const auto& entry : services_) names.push_back(entry.first);
  std::sort(names.begin(), names.end());
  return names;
}

LoadBalancer::LoadBalancer(LoadBalancePolicy policy, std::uint64_t random_seed)
    : policy_(policy), random_(random_seed) {}

std::optional<Instance> LoadBalancer::select(
    const std::string& service, const std::vector<Instance>& instances) {
  ValidateInstances(service, instances);
  if (instances.empty()) return std::nullopt;

  std::lock_guard<std::mutex> lock(mutex_);
  switch (policy_) {
    case LoadBalancePolicy::kRoundRobin: {
      std::uint64_t& cursor = round_robin_cursor_[service];
      const std::size_t index =
          static_cast<std::size_t>(cursor % instances.size());
      ++cursor;
      return instances[index];
    }
    case LoadBalancePolicy::kRandom: {
      std::uniform_int_distribution<std::size_t> distribution(
          0, instances.size() - 1);
      return instances[distribution(random_)];
    }
    case LoadBalancePolicy::kSmoothWeightedRoundRobin: {
      SmoothState& state = smooth_[service];
      std::unordered_set<std::string> live_ids;
      live_ids.reserve(instances.size());
      for (const auto& instance : instances) live_ids.insert(instance.id);
      for (auto it = state.current.begin(); it != state.current.end();) {
        if (live_ids.find(it->first) == live_ids.end()) {
          it = state.current.erase(it);
        } else {
          ++it;
        }
      }

      std::int64_t total = 0;
      std::size_t best = 0;
      for (std::size_t i = 0; i < instances.size(); ++i) {
        const std::int64_t weight =
            static_cast<std::int64_t>(instances[i].weight);
        state.current[instances[i].id] += weight;
        total += weight;
        if (state.current[instances[i].id] >
            state.current[instances[best].id]) {
          best = i;
        }
      }
      // Nginx-style smooth WRR subtracts the total from the selected peer
      // only. Subtracting from everyone would keep re-picking the heaviest
      // peer forever (the unit test below catches that regression).
      state.current[instances[best].id] -= total;
      return instances[best];
    }
  }
  return std::nullopt;
}

void LoadBalancer::reset(const std::string& service) {
  std::lock_guard<std::mutex> lock(mutex_);
  round_robin_cursor_.erase(service);
  smooth_.erase(service);
}

}  // namespace minirpc
