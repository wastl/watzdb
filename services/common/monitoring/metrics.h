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

/**
 * @brief Singleton class for collecting and reporting metrics.
 * 
 * This class handles both internal RPC statistics and external 
 * Prometheus metrics.
 */
class Metrics {
public:
    /**
     * @brief Get the singleton instance of Metrics.
     * @return Reference to the Metrics instance.
     */
    static Metrics& Get();

    /**
     * @brief Initialize metrics with a Prometheus registry.
     * @param registry Shared pointer to the prometheus::Registry.
     */
    void Initialize(std::shared_ptr<prometheus::Registry> registry);

    /**
     * @brief Record an RPC call's metrics.
     * @param service Name of the service.
     * @param method Name of the method.
     * @param status Status of the call (e.g., "OK", "Error").
     * @param latency_ms Latency of the call in milliseconds.
     * @param request_text Optional text representation of the request.
     * @param response_text Optional text representation of the response.
     * @param incoming Whether the RPC is incoming or outgoing.
     */
    void RecordRpc(const std::string& service, const std::string& method, const std::string& status, double latency_ms, 
                   const std::string& request_text = "", const std::string& response_text = "", bool incoming = true);

    /** @brief Update process-level metrics (CPU, memory, threads). */
    void UpdateProcessMetrics();

    /** @brief Get the collected RPC statistics. */
    std::vector<RpcStats> GetRpcStats() const;
    /** @brief Get the recent incoming RPC requests for debug UI. */
    std::vector<RpcRequestInfo> GetIncomingRequests() const;
    /** @brief Get the recent outgoing RPC requests for debug UI. */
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
