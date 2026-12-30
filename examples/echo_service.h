#pragma once

#include <cstdint>
#include <future>
#include <string>

#include "echo.pb.h"
#include "minirpc/rpc_client.h"
#include "minirpc/service_registry.h"

namespace minirpc_examples {

class EchoServiceImpl {
 public:
  explicit EchoServiceImpl(std::string instance_id,
                           std::uint32_t max_delay_ms = 10000);

  void Register(minirpc::ServiceRegistry* registry) const;
  minirpc::EchoReply Echo(const minirpc::EchoRequest& request) const;

 private:
  std::string instance_id_;
  std::uint32_t max_delay_ms_;
};

class EchoStub {
 public:
  static constexpr const char* kServiceName = "minirpc.EchoService";
  static constexpr const char* kMethodName = "Echo";

  explicit EchoStub(minirpc::RpcClient& client) : client_(client) {}

  std::future<minirpc::RpcResult<minirpc::EchoReply>> EchoAsync(
      const minirpc::EchoRequest& request,
      minirpc::CallOptions options = {}) {
    return client_.CallAsync<minirpc::EchoRequest, minirpc::EchoReply>(
        kServiceName, kMethodName, request, options);
  }

 private:
  minirpc::RpcClient& client_;
};

}  // namespace minirpc_examples
