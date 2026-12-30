#include "minirpc/status.h"

namespace minirpc {

const char* RpcCodeName(RpcStatusCode code) {
  switch (code) {
    case RPC_OK: return "OK";
    case RPC_CANCELLED: return "CANCELLED";
    case RPC_UNKNOWN: return "UNKNOWN";
    case RPC_INVALID_ARGUMENT: return "INVALID_ARGUMENT";
    case RPC_DEADLINE_EXCEEDED: return "DEADLINE_EXCEEDED";
    case RPC_UNKNOWN_SERVICE: return "UNKNOWN_SERVICE";
    case RPC_UNKNOWN_METHOD: return "UNKNOWN_METHOD";
    case RPC_ALREADY_EXISTS: return "ALREADY_EXISTS";
    case RPC_RESOURCE_EXHAUSTED: return "RESOURCE_EXHAUSTED";
    case RPC_NOT_CONNECTED: return "NOT_CONNECTED";
    case RPC_DISCONNECTED: return "DISCONNECTED";
    case RPC_CLOSED: return "CLOSED";
    case RPC_INTERNAL: return "INTERNAL";
    case RPC_UNAVAILABLE: return "UNAVAILABLE";
    case RPC_PROTOCOL_ERROR: return "PROTOCOL_ERROR";
    default: break;
  }
  return "UNKNOWN_CODE";
}

bool IsValidRpcCode(int value) {
  return value >= static_cast<int>(RPC_OK) &&
         value <= static_cast<int>(RPC_PROTOCOL_ERROR);
}

}  // namespace minirpc
