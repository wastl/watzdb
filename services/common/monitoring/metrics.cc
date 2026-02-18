#include "services/common/monitoring/metrics.h"
#include "services/common/system_info.h"
#include "absl/log/log.h"
#include <google/protobuf/text_format.h>
#include <chrono>
#include <ctime>

namespace watzdb {

Metrics& Metrics::Get() {
    static Metrics instance;
    return instance;
}

Metrics::Metrics() {}

void Metrics::Initialize(std::shared_ptr<prometheus::Registry> registry) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    registry_ = registry;
    
    rpc_count_family_ = &prometheus::BuildCounter()
        .Name("rpc_request_count")
        .Help("Counter of RPC requests")
        .Register(*registry_);
        
    rpc_error_family_ = &prometheus::BuildCounter()
        .Name("rpc_request_errors")
        .Help("Counter of failed RPC requests")
        .Register(*registry_);
        
    rpc_latency_family_ = &prometheus::BuildHistogram()
        .Name("rpc_request_latency")
        .Help("Histogram of RPC latencies in ms")
        .Register(*registry_);
        
    mem_rss_family_ = &prometheus::BuildGauge()
        .Name("mem_rss")
        .Help("Memory RSS used by process")
        .Register(*registry_);
        
    mem_vss_ = &prometheus::BuildGauge()
        .Name("mem_vss")
        .Help("Memory VSS used by process")
        .Register(*registry_);

    num_threads_family_ = &prometheus::BuildGauge()
        .Name("num_threads")
        .Help("Current number of threads")
        .Register(*registry_);

    // Additional gauges for Monitoring charts
    cpu_seconds_total_family_ = &prometheus::BuildGauge()
        .Name("process_cpu_seconds_total")
        .Help("Total user+system CPU time consumed by the process in seconds")
        .Register(*registry_);

    disk_used_bytes_family_ = &prometheus::BuildGauge()
        .Name("disk_used_bytes")
        .Help("Approximate disk usage in bytes for the primary data path (DB if present)")
        .Register(*registry_);

    auto& found_family = prometheus::BuildGauge()
        .Name("found")
        .Help("Set to one if the task is found")
        .Register(*registry_);
    found_family.Add({}).Set(1);
}

void Metrics::RecordRpc(const std::string& service, const std::string& method, const std::string& status, double latency_ms,
                         const std::string& request_text, const std::string& response_text, bool incoming) {
    if (status == "OK") {
        VLOG(1) << "RPC " << service << "." << method << " succeeded in " << latency_ms << "ms";
    } else {
        VLOG(1) << "RPC " << service << "." << method << " failed with status " << status << " in " << latency_ms << "ms";
    }

    {
        std::lock_guard<std::mutex> lock(registry_mutex_);
        if (rpc_count_family_) {
            try {
                rpc_count_family_->Add({{"service", service}, {"method", method}}).Increment();
                if (status != "OK") {
                    rpc_error_family_->Add({{"service", service}, {"method", method}}).Increment();
                }
                rpc_latency_family_->Add({{"service", service}, {"method", method}}, 
                                          prometheus::Histogram::BucketBoundaries{0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0})
                                          .Observe(latency_ms);
            } catch (const std::exception& e) {
                LOG(WARNING) << "Metrics: Exception in prometheus recording: " << e.what();
            } catch (...) {
                LOG(WARNING) << "Metrics: Unknown exception in prometheus recording";
            }
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto& ms = stats_[{service, method}];
    ms.calls++;
    if (status != "OK") ms.errors++;
    ms.total_latency_ms += latency_ms;

    RpcRequestInfo info;
    info.service = service;
    info.method = method;
    info.latency_ms = latency_ms;
    info.status = status;
    
    auto now = std::chrono::system_clock::now();
    std::time_t now_c = std::chrono::system_clock::to_time_t(now);
    char buf[100];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", std::localtime(&now_c));
    info.start_time = buf;
    info.request_text = request_text;
    info.response_text = response_text;

    if (incoming) {
        incoming_requests_.push_front(info);
        if (incoming_requests_.size() > 5) {
            incoming_requests_.pop_back();
        }
    } else {
        outgoing_requests_.push_front(info);
        if (outgoing_requests_.size() > 5) {
            outgoing_requests_.pop_back();
        }
    }
}

void Metrics::UpdateProcessMetrics() {
    auto info = SystemInfo::Get().GetProcessInfo();
    std::lock_guard<std::mutex> lock(registry_mutex_);
    if (mem_rss_family_) {
        mem_rss_family_->Add({}).Set(info.mem_rss);
        mem_vss_->Add({}).Set(info.mem_vss);
    }
    if (num_threads_family_) {
        num_threads_family_->Add({}).Set(SystemInfo::Get().GetNumThreads());
    }
    if (cpu_seconds_total_family_) {
        cpu_seconds_total_family_->Add({}).Set(info.cpu_usage);
    }
    if (disk_used_bytes_family_) {
        auto& sys = SystemInfo::Get();
        auto stats = sys.GetStorageStats(sys.GetDbPath());
        // Fallback to raft log or log file if DB path not set
        if (stats.path.empty()) stats = sys.GetStorageStats(sys.GetRaftLogPath());
        if (stats.path.empty()) stats = sys.GetStorageStats(sys.GetLogFile());
        disk_used_bytes_family_->Add({}).Set((double)stats.size_bytes);
    }
}

std::vector<RpcStats> Metrics::GetRpcStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<RpcStats> result;
    for (const auto& [key, ms] : stats_) {
        result.push_back({key.first, key.second, ms.calls, ms.errors, ms.total_latency_ms / ms.calls});
    }
    return result;
}

std::vector<RpcRequestInfo> Metrics::GetIncomingRequests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::vector<RpcRequestInfo>(incoming_requests_.begin(), incoming_requests_.end());
}

std::vector<RpcRequestInfo> Metrics::GetOutgoingRequests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::vector<RpcRequestInfo>(outgoing_requests_.begin(), outgoing_requests_.end());
}

} // namespace watzdb
