#ifndef WATZDB_SERVICES_COMMON_STATUS_RPC_TRACE_H
#define WATZDB_SERVICES_COMMON_STATUS_RPC_TRACE_H

#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <vector>
#include <google/protobuf/message.h>

#include "services/common/status/status_types.h"

namespace watzdb {

// Lightweight, UI-focused RPC tracing that is independent from Prometheus metrics.
// Stores recent incoming/outgoing RPCs and aggregates simple stats for the Status UI.
class RpcTrace {
public:
    static RpcTrace& Get();

    // Record a single RPC invocation. `incoming` distinguishes server vs client side.
    void Record(const std::string& service,
                const std::string& method,
                const std::string& status,
                double latency_ms,
                const google::protobuf::Message* request = nullptr,
                const google::protobuf::Message* response = nullptr,
                bool incoming = true);

    std::vector<RpcStats> GetRpcStats() const;
    std::vector<RpcRequestInfo> GetIncomingRequests() const;
    std::vector<RpcRequestInfo> GetOutgoingRequests() const;

private:
    RpcTrace() = default;

    struct MethodStats {
        long calls = 0;
        long errors = 0;
        double total_latency_ms = 0.0;
    };

    mutable std::mutex mutex_;
    std::map<std::pair<std::string, std::string>, MethodStats> stats_;
    std::deque<RpcRequestInfo> incoming_requests_;
    std::deque<RpcRequestInfo> outgoing_requests_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_RPC_TRACE_H
