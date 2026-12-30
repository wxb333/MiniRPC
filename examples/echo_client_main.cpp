#include <chrono>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <map>
#include <string>

#include "cli_common.h"
#include "echo_service.h"
#include "minirpc/rpc_client.h"

int main(int argc, char** argv) {
  try {
    std::map<std::string, std::string> flags;
    if (!minirpc_examples::ParseFlags(argc, argv, &flags)) return 2;
    minirpc_examples::UseQuietDefaultLogLevel();
    const std::string host =
        minirpc_examples::FlagString(flags, "host", "127.0.0.1");
    const std::uint16_t port = minirpc_examples::PortFlag(flags, 50051);
    const std::string instance_id =
        minirpc_examples::FlagString(flags, "instance-id", "echo-1");
    const std::string message =
        minirpc_examples::FlagString(flags, "message", "hello");
    const std::uint64_t delay_ms =
        minirpc_examples::FlagUnsigned(flags, "delay-ms", 0);
    const std::uint64_t timeout_ms =
        minirpc_examples::FlagUnsigned(flags, "timeout-ms", 1000);
    const std::uint64_t repeat =
        minirpc_examples::FlagUnsigned(flags, "repeat", 1);
    const std::uint64_t wait_ms =
        minirpc_examples::FlagUnsigned(flags, "wait-ms", 2000);
    const std::uint64_t heartbeat_ms =
        minirpc_examples::FlagUnsigned(flags, "heartbeat-ms", 0);
    const std::uint64_t injected_error =
        minirpc_examples::FlagUnsigned(flags, "injected-error", 0);

    minirpc::RpcClientOptions client_options;
    client_options.channel.heartbeatInterval =
        std::chrono::milliseconds(heartbeat_ms);
    client_options.channel.heartbeatTimeout = std::chrono::milliseconds(
        minirpc_examples::FlagUnsigned(flags, "heartbeat-timeout-ms", 2000));
    minirpc::RpcClient client(client_options);
    client.addService(
        "minirpc.EchoService",
        {minirpc::Instance{instance_id, host, port, 1}});
    if (!client.connectAll(std::chrono::milliseconds(wait_ms))) {
      std::cerr << "CONNECT_FAILED endpoint=" << host << ":" << port << "\n";
      return 2;
    }

    minirpc_examples::EchoStub stub(client);
    int exit_code = 0;
    for (std::uint64_t i = 0; i < repeat; ++i) {
      minirpc::EchoRequest request;
      request.set_message(message);
      request.set_delay_ms(static_cast<std::uint32_t>(delay_ms));
      request.set_injected_error(
          static_cast<minirpc::RpcStatusCode>(injected_error));
      minirpc::CallOptions call;
      call.timeout = std::chrono::milliseconds(timeout_ms);
      const auto result = stub.EchoAsync(request, call).get();
      const minirpc::RpcCallInfo& info = result.info();
      std::cout << "status=" << minirpc::RpcCodeName(result.error().code)
                << " request_id=" << info.requestId
                << " generation=" << info.connectionGeneration
                << " endpoint=" << info.targetEndpoint
                << " elapsed_ms=" << std::fixed << std::setprecision(3)
                << static_cast<double>(info.elapsed.count()) / 1000.0;
      if (result.ok()) {
        std::cout << " instance=" << result.value().instance_id()
                  << " reply=" << result.value().message();
      } else {
        std::cout << " origin=" << (result.error().remote ? "remote" : "local")
                  << " message=" << result.error().message;
        exit_code = 3;
      }
      std::cout << "\n";
    }
    return exit_code;
  } catch (const std::exception& ex) {
    std::cerr << "FATAL: " << ex.what() << "\n";
    return 1;
  }
}
