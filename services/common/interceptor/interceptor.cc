#include "services/common/interceptor/interceptor.h"
#include "services/common/status/rpc_trace.h"
#include "services/common/monitoring/metrics.h"
#include <grpcpp/impl/codegen/interceptor_common.h>
#include <google/protobuf/message.h>
#include "absl/log/log.h"
#include "absl/strings/str_split.h"

namespace watzdb {

TracingInterceptor::TracingInterceptor(const std::string& service, const std::string& method, bool incoming)
    : incoming_(incoming), service_name_(service), method_name_(method) {
    start_time_ = std::chrono::steady_clock::now();
}

void TracingInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {

    bool finished = false;
    if (incoming_) {
        if (methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::PRE_SEND_STATUS)) {
            finished = true;
        }
    } else {
        if (methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::POST_RECV_STATUS)) {
            finished = true;
        }
    }

    if (finished) {
        auto end_time = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end_time - start_time_).count();
        
        grpc::Status status;
        if (incoming_) {
            status = methods->GetSendStatus();
        } else {
            status = *methods->GetRecvStatus();
        }
        std::string status_str = status.ok() ? "OK" : std::to_string(status.error_code());
        
        RpcTrace::Get().Record(service_name_, method_name_, status_str, latency_ms, request_, response_, incoming_);
        Metrics::Get().RecordRpc(service_name_, method_name_, status_str, latency_ms, request_, response_, incoming_);
    }
    
    methods->Proceed();
}

grpc::experimental::Interceptor* TracingInterceptorFactory::CreateServerInterceptor(grpc::experimental::ServerRpcInfo* info) {
    std::string method_full = info->method(); // e.g. /watzdb.Watzmann/Get
    std::vector<std::string> parts = absl::StrSplit(method_full, '/', absl::SkipEmpty());
    std::string service = "Unknown";
    std::string method = "Unknown";
    if (parts.size() >= 2) {
        service = parts[0];
        method = parts[1];
    }
    return new TracingInterceptor(service, method, true);
}

grpc::experimental::Interceptor* ClientTracingInterceptorFactory::CreateClientInterceptor(grpc::experimental::ClientRpcInfo* info) {
    std::string method_full = info->method(); // e.g. /watzdb.Watzmann/Get
    std::vector<std::string> parts = absl::StrSplit(method_full, '/', absl::SkipEmpty());
    std::string service = "Unknown";
    std::string method = "Unknown";
    if (parts.size() >= 2) {
        service = parts[0];
        method = parts[1];
    }
    return new TracingInterceptor(service, method, false);
}

} // namespace watzdb
