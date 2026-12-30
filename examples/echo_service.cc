#include "echo_service.h"

#include <chrono>
#include <thread>
#include <utility>

#include "minirpc/status.h"

namespace minirpc_examples {

EchoServiceImpl::EchoServiceImpl(std::string instance_id,
                                 std::uint32_t max_delay_ms)
    : instance_id_(std::move(instance_id)), max_delay_ms_(max_delay_ms) {}

void EchoServiceImpl::Register(minirpc::ServiceRegistry* registry) const {
  registry->Register<minirpc::EchoRequest, minirpc::EchoReply>(
      "minirpc.EchoService", "Echo",
      [this](const minirpc::EchoRequest& request) { return Echo(request); });
}

minirpc::EchoReply EchoServiceImpl::Echo(
    const minirpc::EchoRequest& request) const {
  if (request.delay_ms() > max_delay_ms_) {
    throw minirpc::RpcException(
        minirpc::RPC_INVALID_ARGUMENT,
        "EchoRequest.delay_ms exceeds the configured test limit");
  }
  if (request.delay_ms() > 0) {
    // This is a test-only hook and runs on a business worker, never on the
    // Muduo I/O thread.
    std::this_thread::sleep_for(
        std::chrono::milliseconds(request.delay_ms()));
  }
  if (request.injected_error() != minirpc::RPC_OK) {
    throw minirpc::RpcException(request.injected_error(),
                                "injected EchoService business error");
  }
  minirpc::EchoReply reply;
  reply.set_message(request.message());
  reply.set_instance_id(instance_id_);
  return reply;
}

}  // namespace minirpc_examples
