#ifndef WATZDB_SERVICES_COMMON_METRICS_H
#define WATZDB_SERVICES_COMMON_METRICS_H

#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <prometheus/histogram.h>
#include <prometheus/gauge.h>
#include <string>
#include <mutex>
#include <deque>
#include <google/protobuf/message.h>
#include "services/common/status/status_types.h"

namespace watzdb {

class Metrics {
public:
    static Metrics& Get();

    void Initialize(std::shared_ptr<prometheus::Registry> registry);

    void RecordRpc(const std::string& service, const std::string& method, const std::string& status, double latency_ms, 
                   const std::string& request_text = "", const std::string& response_text = "", bool incoming = true);

    void UpdateProcessMetrics();

    std::vector<RpcStats> GetRpcStats() const;
    std::vector<RpcRequestInfo> GetIncomingRequests() const;
    std::vector<RpcRequestInfo> GetOutgoingRequests() const;

private:
    Metrics();

    std::shared_ptr<prometheus::Registry> registry_;
    
    std::mutex registry_mutex_;
    prometheus::Family<prometheus::Counter>* rpc_count_family_{nullptr};
    prometheus::Family<prometheus::Counter>* rpc_error_family_{nullptr};
    prometheus::Family<prometheus::Histogram>* rpc_latency_family_{nullptr};
    
    // Process/resource gauges
    prometheus::Family<prometheus::Gauge>* mem_rss_family_{nullptr};
    prometheus::Family<prometheus::Gauge>* mem_vss_{nullptr};
    prometheus::Family<prometheus::Gauge>* num_threads_family_{nullptr};
    prometheus::Family<prometheus::Gauge>* cpu_seconds_total_family_{nullptr};
    prometheus::Family<prometheus::Gauge>* disk_used_bytes_family_{nullptr};

    struct MethodStats {
        long calls = 0;
        long errors = 0;
        double total_latency_ms = 0;
    };

    mutable std::mutex mutex_;
    std::map<std::pair<std::string, std::string>, MethodStats> stats_;
    std::deque<RpcRequestInfo> incoming_requests_;
    std::deque<RpcRequestInfo> outgoing_requests_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_METRICS_H
