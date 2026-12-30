#pragma once

#include <cstdint>
#include <future>
#include <string>
#include <utility>

#include "minirpc/rpc_client.h"
#include "minirpc/service_registry.h"
#include "stats.pb.h"

namespace minirpc_examples {

constexpr std::size_t kMaxStatsValues = 10000;

// Throws RpcException(RPC_INVALID_ARGUMENT) for empty input, more than
// kMaxStatsValues elements, or a sum outside signed int64.
minirpc::SummaryReply ComputeSummary(const minirpc::SummaryRequest& request,
                                     const std::string& instance_id);

class StatsServiceImpl {
 public:
  explicit StatsServiceImpl(std::string instance_id)
      : instance_id_(std::move(instance_id)) {}

  void Register(minirpc::ServiceRegistry* registry) const;
  minirpc::SummaryReply Summary(const minirpc::SummaryRequest& request) const;

 private:
  std::string instance_id_;
};

class StatsStub {
 public:
  static constexpr const char* kServiceName = "minirpc.StatsService";
  static constexpr const char* kMethodName = "Summary";

  explicit StatsStub(minirpc::RpcClient& client) : client_(client) {}

  std::future<minirpc::RpcResult<minirpc::SummaryReply>> SummaryAsync(
      const minirpc::SummaryRequest& request,
      minirpc::CallOptions options = {}) {
    return client_.CallAsync<minirpc::SummaryRequest, minirpc::SummaryReply>(
        kServiceName, kMethodName, request, options);
  }

 private:
  minirpc::RpcClient& client_;
};

}  // namespace minirpc_examples
