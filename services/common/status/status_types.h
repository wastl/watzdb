#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_TYPES_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_TYPES_H

#include <string>
#include <vector>

namespace watzdb {

struct RpcStats {
    std::string service;
    std::string method;
    long call_count;
    long error_count;
    double avg_latency_ms;
};

struct RpcRequestInfo {
    std::string service;
    std::string method;
    std::string status;
    double latency_ms;
    std::string start_time;
    std::string request_text;
    std::string response_text;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_STATUS_TYPES_H
