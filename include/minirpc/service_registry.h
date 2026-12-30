#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <shared_mutex>
#include <string>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <map>

#include <google/protobuf/message.h>

#include "minirpc/status.h"

namespace minirpc {

bool IsValidRpcMethodName(const std::string& value);

// Startup-time registration of typed unary handlers. After freeze() the table
// is read-only and concurrent lookups are safe. A returned Route pointer stays
// valid for the lifetime of the registry because registration is closed.
class ServiceRegistry {
 public:
  using RawInvoke = std::function<bool(const std::string& request_payload,
                                       std::string* reply_payload,
                                       RpcError* error)>;

  struct Route {
    std::string service;
    std::string method;
    RawInvoke invoke;
  };

  enum class LookupResult {
    kFound,
    kUnknownService,
    kUnknownMethod,
  };

  ServiceRegistry() = default;
  ServiceRegistry(const ServiceRegistry&) = delete;
  ServiceRegistry& operator=(const ServiceRegistry&) = delete;

  // Register<Request, Reply>(service, method, handler). Registering the same
  // (service, method) twice throws std::invalid_argument; modifying a frozen
  // registry throws std::logic_error.
  template <typename Request, typename Reply, typename Handler>
  void Register(const std::string& service, const std::string& method,
                Handler&& handler) {
    static_assert(std::is_base_of<google::protobuf::Message, Request>::value,
                  "Request must be a generated protobuf Message");
    static_assert(std::is_base_of<google::protobuf::Message, Reply>::value,
                  "Reply must be a generated protobuf Message");
    static_assert(
        std::is_convertible<std::invoke_result_t<Handler, const Request&>,
                            Reply>::value,
        "handler must return Reply or something convertible to Reply");
    if (!IsValidRpcMethodName(service) || !IsValidRpcMethodName(method)) {
      throw std::invalid_argument(
          "service and method must be non-empty, <= 128 bytes and contain no NUL");
    }

    auto typed_handler = std::function<Reply(const Request&)>(
        std::forward<Handler>(handler));
    RawInvoke invoke = [typed_handler](
                           const std::string& request_payload,
                           std::string* reply_payload, RpcError* error) -> bool {
      Request request;
      if (!request.ParseFromString(request_payload)) {
        if (error) *error = RpcError::Local(RPC_INVALID_ARGUMENT,
                                            "failed to parse request protobuf");
        return false;
      }
      try {
        Reply reply = typed_handler(request);
        if (!reply.SerializeToString(reply_payload)) {
          if (error) *error = RpcError::Local(RPC_INTERNAL,
                                              "failed to serialize reply protobuf");
          return false;
        }
        if (error) *error = RpcError::Ok();
        return true;
      } catch (const RpcException& ex) {
        if (error) {
          *error = RpcError::Local(
              ex.code() == RPC_OK ? RPC_INTERNAL : ex.code(), ex.message());
        }
        return false;
      } catch (const std::exception& ex) {
        if (error) {
          *error = RpcError::Local(
              RPC_INTERNAL, std::string("business handler threw: ") + ex.what());
        }
        return false;
      } catch (...) {
        if (error) {
          *error = RpcError::Local(RPC_INTERNAL,
                                   "business handler threw an unknown exception");
        }
        return false;
      }
    };

    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (frozen_) {
      throw std::logic_error("ServiceRegistry is frozen after server start");
    }
    const auto key = std::make_pair(service, method);
    if (routes_.find(key) != routes_.end()) {
      throw std::invalid_argument("duplicate RPC registration: " + service +
                                  "." + method);
    }
    std::unique_ptr<Route> route(new Route());
    route->service = service;
    route->method = method;
    route->invoke = std::move(invoke);
    routes_.emplace(key, std::move(route));
    services_.insert(service);
  }

  // No more registrations are allowed after this call.
  void freeze();
  bool frozen() const;

  LookupResult Lookup(const std::string& service, const std::string& method,
                      const Route** route) const;

  std::size_t routeCount() const;
  std::size_t serviceCount() const;

 private:
  mutable std::shared_mutex mutex_;
  bool frozen_ = false;
  std::map<std::pair<std::string, std::string>, std::unique_ptr<Route>> routes_;
  std::unordered_set<std::string> services_;
};

}  // namespace minirpc
