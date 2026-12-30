#include "minirpc/service_registry.h"

#include <mutex>

#include "minirpc/envelope.h"

namespace minirpc {

bool IsValidRpcMethodName(const std::string& value) {
  return !value.empty() && value.size() <= kMaxServiceNameLength &&
         value.find('\0') == std::string::npos;
}

void ServiceRegistry::freeze() {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  frozen_ = true;
}

bool ServiceRegistry::frozen() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return frozen_;
}

ServiceRegistry::LookupResult ServiceRegistry::Lookup(
    const std::string& service, const std::string& method,
    const Route** route) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  const auto it = routes_.find(std::make_pair(service, method));
  if (it != routes_.end()) {
    if (route) *route = it->second.get();
    return LookupResult::kFound;
  }
  if (route) *route = nullptr;
  if (services_.find(service) == services_.end()) {
    return LookupResult::kUnknownService;
  }
  return LookupResult::kUnknownMethod;
}

std::size_t ServiceRegistry::routeCount() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return routes_.size();
}

std::size_t ServiceRegistry::serviceCount() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return services_.size();
}

}  // namespace minirpc
