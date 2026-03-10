#include "services/common/interceptor/rpc_log_interceptor.h"
#include "absl/log/log.h"
#include "absl/strings/str_split.h"
#include "absl/strings/str_format.h"
#include "services/common/monitoring/metrics.h"
#include <vector>

namespace watzdb {

RpcLogInterceptor::RpcLogInterceptor(std::string service, std::string method, FileLogSink* sink)
    : service_name_(std::move(service)), method_name_(std::move(method)), sink_(sink) {
    start_time_ = std::chrono::steady_clock::now();
}

void RpcLogInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {
    if (methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::PRE_SEND_STATUS)) {
        auto end_time = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end_time - start_time_).count();
        
        grpc::Status status = methods->GetSendStatus();
        std::string status_str = status.ok() ? "OK" : std::to_string(status.error_code());
        
        // Record to centralized metrics
        Metrics::Get().RecordRpc(service_name_, method_name_, status_str, latency_ms, true);

        if (sink_) {
            LOG(INFO).ToSinkOnly(sink_) << absl::StrFormat(
                "%s/%s %s %.2fms", service_name_, method_name_, status_str, latency_ms);
        }
    }
    methods->Proceed();
}

grpc::experimental::Interceptor* RpcLogInterceptorFactory::CreateServerInterceptor(grpc::experimental::ServerRpcInfo* info) {
    std::string method_full = info->method(); 
    std::vector<std::string> parts = absl::StrSplit(method_full, '/', absl::SkipEmpty());
    std::string service = "Unknown";
    std::string method = "Unknown";
    if (parts.size() >= 2) {
        service = parts[0];
        method = parts[1];
    }
    return new RpcLogInterceptor(service, method, sink_);
}

} // namespace watzdb
