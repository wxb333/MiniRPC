#include "stats_service.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "minirpc/status.h"

namespace minirpc_examples {

minirpc::SummaryReply ComputeSummary(const minirpc::SummaryRequest& request,
                                     const std::string& instance_id) {
  if (request.values_size() == 0) {
    throw minirpc::RpcException(minirpc::RPC_INVALID_ARGUMENT,
                                "values must not be empty");
  }
  if (static_cast<std::size_t>(request.values_size()) > kMaxStatsValues) {
    throw minirpc::RpcException(
        minirpc::RPC_INVALID_ARGUMENT,
        "values exceeds the limit of 10000 elements");
  }

  std::int64_t sum = 0;
  std::int64_t minimum = request.values(0);
  std::int64_t maximum = request.values(0);
  for (int i = 0; i < request.values_size(); ++i) {
    const std::int64_t value = request.values(i);
    if ((value > 0 &&
         sum > std::numeric_limits<std::int64_t>::max() - value) ||
        (value < 0 &&
         sum < std::numeric_limits<std::int64_t>::min() - value)) {
      throw minirpc::RpcException(
          minirpc::RPC_INVALID_ARGUMENT,
          "sum overflows signed int64; the request is rejected");
    }
    sum += value;
    minimum = std::min(minimum, value);
    maximum = std::max(maximum, value);
  }

  minirpc::SummaryReply reply;
  reply.set_count(static_cast<std::uint32_t>(request.values_size()));
  reply.set_min(minimum);
  reply.set_max(maximum);
  reply.set_sum(sum);
  reply.set_mean(static_cast<double>(sum) /
                 static_cast<double>(request.values_size()));
  reply.set_instance_id(instance_id);
  return reply;
}

void StatsServiceImpl::Register(minirpc::ServiceRegistry* registry) const {
  registry->Register<minirpc::SummaryRequest, minirpc::SummaryReply>(
      "minirpc.StatsService", "Summary",
      [this](const minirpc::SummaryRequest& request) { return Summary(request); });
}

minirpc::SummaryReply StatsServiceImpl::Summary(
    const minirpc::SummaryRequest& request) const {
  return ComputeSummary(request, instance_id_);
}

}  // namespace minirpc_examples
