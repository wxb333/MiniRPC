#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

#include "cli_common.h"
#include "minirpc/rpc_server.h"
#include "minirpc/service_registry.h"
#include "stats_service.h"

int main(int argc, char** argv) {
  try {
    std::map<std::string, std::string> flags;
    if (!minirpc_examples::ParseFlags(argc, argv, &flags)) return 2;
    minirpc_examples::UseQuietDefaultLogLevel();
    minirpc_examples::InstallStopHandlers();

    minirpc::ServerOptions options;
    options.listenAddress =
        minirpc_examples::FlagString(flags, "host", "127.0.0.1");
    options.port = minirpc_examples::PortFlag(flags, 50052);
    options.workerThreads =
        minirpc_examples::FlagUnsigned(flags, "workers", 4);
    options.maxQueueSize = minirpc_examples::FlagUnsigned(flags, "queue", 256);
    options.maxInFlightPerConnection =
        minirpc_examples::FlagUnsigned(flags, "max-inflight", 64);
    options.maxBodyBytes = static_cast<std::uint32_t>(
        minirpc_examples::FlagUnsigned(flags, "max-body-bytes",
                                       minirpc::kDefaultMaxBodyBytes));
    options.shutdownDrainTimeout = std::chrono::milliseconds(
        minirpc_examples::FlagUnsigned(flags, "drain-ms", 2000));
    options.logRequests = minirpc_examples::FlagBool(flags, "log-requests");
    const std::string instance_id =
        minirpc_examples::FlagString(flags, "instance-id", "stats-1");

    minirpc_examples::StatsServiceImpl service(instance_id);
    minirpc::ServiceRegistry registry;
    service.Register(&registry);
    minirpc::RpcServer server(options, registry);
    std::string error;
    if (!server.start(&error)) {
      std::cerr << "START_FAILED: " << error << "\n";
      return 1;
    }

    std::cout << "READY service=minirpc.StatsService host="
              << options.listenAddress << " port=" << options.port
              << " instance=" << instance_id
              << " workers=" << options.workerThreads
              << " queue=" << options.maxQueueSize << std::endl;

    minirpc_examples::WaitForStop();
    server.stop();
    std::cout << "STOPPED service=minirpc.StatsService" << std::endl;
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "FATAL: " << ex.what() << "\n";
    return 1;
  }
}
