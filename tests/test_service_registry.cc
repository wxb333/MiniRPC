#include <gtest/gtest.h>

#include <stdexcept>
#include <string>

#include "echo.pb.h"
#include "minirpc/envelope.h"
#include "minirpc/service_registry.h"
#include "minirpc/status.h"

namespace {

using minirpc::EchoReply;
using minirpc::EchoRequest;
using minirpc::RpcError;
using minirpc::RpcException;
using minirpc::ServiceRegistry;

EchoReply EchoHandler(const EchoRequest& request) {
  EchoReply reply;
  reply.set_message("echo:" + request.message());
  reply.set_instance_id("unit");
  return reply;
}

void RegisterDuplicate(ServiceRegistry& registry) {
  registry.Register<EchoRequest, EchoReply>("unit.Echo", "Echo", &EchoHandler);
}

void RegisterAfterFreeze(ServiceRegistry& registry) {
  registry.Register<EchoRequest, EchoReply>("unit.Echo", "Another", &EchoHandler);
}

void RegisterEmptyService(ServiceRegistry& registry) {
  registry.Register<EchoRequest, EchoReply>("", "M", &EchoHandler);
}

void RegisterEmptyMethod(ServiceRegistry& registry) {
  registry.Register<EchoRequest, EchoReply>("svc", "", &EchoHandler);
}

void RegisterTooLongService(ServiceRegistry& registry) {
  registry.Register<EchoRequest, EchoReply>(
      std::string(minirpc::kMaxServiceNameLength + 1, 's'), "M", &EchoHandler);
}

bool Invoke(const ServiceRegistry::Route* route, const std::string& payload,
            std::string* reply_payload, RpcError* error) {
  return route->invoke(payload, reply_payload, error);
}

}  // namespace

TEST(ServiceRegistryTest, TypedDispatchAndErrorMapping) {
  ServiceRegistry registry;
  registry.Register<EchoRequest, EchoReply>("unit.Echo", "Echo", &EchoHandler);
  registry.Register<EchoRequest, EchoReply>(
      "unit.Echo", "ThrowsRpc",
      [](const EchoRequest&) -> EchoReply {
        throw RpcException(minirpc::RPC_RESOURCE_EXHAUSTED, "busy");
      });
  registry.Register<EchoRequest, EchoReply>(
      "unit.Echo", "ThrowsStd", [](const EchoRequest&) -> EchoReply {
        throw std::runtime_error("business exploded");
      });
  registry.Register<EchoRequest, EchoReply>(
      "unit.Echo", "ThrowsUnknown", [](const EchoRequest&) -> EchoReply {
        throw 17;
      });
  EXPECT_THROW(RegisterDuplicate(registry), std::invalid_argument);

  registry.freeze();
  EXPECT_TRUE(registry.frozen());
  EXPECT_THROW(RegisterAfterFreeze(registry), std::logic_error);
  EXPECT_EQ(registry.routeCount(), 4u);
  EXPECT_EQ(registry.serviceCount(), 1u);

  const ServiceRegistry::Route* echo_route = nullptr;
  ASSERT_EQ(registry.Lookup("unit.Echo", "Echo", &echo_route),
            ServiceRegistry::LookupResult::kFound);
  ASSERT_NE(echo_route, nullptr);
  EXPECT_EQ(registry.Lookup("unit.Echo", "Nope", &echo_route),
            ServiceRegistry::LookupResult::kUnknownMethod);
  EXPECT_EQ(registry.Lookup("unit.Missing", "Echo", &echo_route),
            ServiceRegistry::LookupResult::kUnknownService);

  echo_route = nullptr;
  ASSERT_EQ(registry.Lookup("unit.Echo", "Echo", &echo_route),
            ServiceRegistry::LookupResult::kFound);
  EchoRequest request;
  request.set_message("hello");
  std::string payload;
  ASSERT_TRUE(request.SerializeToString(&payload));
  std::string reply_payload;
  RpcError error;
  ASSERT_TRUE(Invoke(echo_route, payload, &reply_payload, &error)) << error.message;
  EXPECT_TRUE(error.ok());
  EchoReply reply;
  ASSERT_TRUE(reply.ParseFromString(reply_payload));
  EXPECT_EQ(reply.message(), "echo:hello");
  EXPECT_EQ(reply.instance_id(), "unit");

  EXPECT_FALSE(Invoke(echo_route, "not-a-protobuf", &reply_payload, &error));
  EXPECT_EQ(error.code, minirpc::RPC_INVALID_ARGUMENT);
  EXPECT_FALSE(error.remote);

  const ServiceRegistry::Route* throwing = nullptr;
  ASSERT_EQ(registry.Lookup("unit.Echo", "ThrowsRpc", &throwing),
            ServiceRegistry::LookupResult::kFound);
  EXPECT_FALSE(Invoke(throwing, payload, &reply_payload, &error));
  EXPECT_EQ(error.code, minirpc::RPC_RESOURCE_EXHAUSTED);
  EXPECT_EQ(error.message, "busy");

  ASSERT_EQ(registry.Lookup("unit.Echo", "ThrowsStd", &throwing),
            ServiceRegistry::LookupResult::kFound);
  EXPECT_FALSE(Invoke(throwing, payload, &reply_payload, &error));
  EXPECT_EQ(error.code, minirpc::RPC_INTERNAL);
  EXPECT_NE(error.message.find("business exploded"), std::string::npos);

  ASSERT_EQ(registry.Lookup("unit.Echo", "ThrowsUnknown", &throwing),
            ServiceRegistry::LookupResult::kFound);
  EXPECT_FALSE(Invoke(throwing, payload, &reply_payload, &error));
  EXPECT_EQ(error.code, minirpc::RPC_INTERNAL);
}

TEST(ServiceRegistryTest, RejectsInvalidNamesAndEmptyHandler) {
  ServiceRegistry registry;
  EXPECT_THROW(RegisterEmptyService(registry), std::invalid_argument);
  EXPECT_THROW(RegisterEmptyMethod(registry), std::invalid_argument);
  EXPECT_THROW(RegisterTooLongService(registry), std::invalid_argument);
}
