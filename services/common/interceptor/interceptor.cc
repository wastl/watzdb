#include "services/common/interceptor/interceptor.h"
#include "services/common/status/rpc_trace.h"
#include "services/common/monitoring/metrics.h"
#include <grpcpp/impl/codegen/interceptor_common.h>
#include <google/protobuf/message.h>
#include <google/protobuf/text_format.h>
#include "absl/log/log.h"
#include "absl/strings/str_split.h"

namespace watzdb {

TracingInterceptor::TracingInterceptor(const std::string& service, const std::string& method, bool incoming)
    : incoming_(incoming), service_name_(service), method_name_(method) {
    start_time_ = std::chrono::steady_clock::now();
}

void TracingInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {

    // Capture request/response messages when they pass through
    // - Server (incoming_ == true):
    //   - Request is received -> use GetRecvMessage on PRE/POST_RECV_MESSAGE
    //   - Response is sent   -> use GetSendMessage on PRE_SEND_MESSAGE
    // - Client (incoming_ == false):
    //   - Request is sent    -> use GetSendMessage on PRE_SEND_MESSAGE
    //   - Response is received -> use GetRecvMessage on PRE/POST_RECV_MESSAGE
    if (methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::PRE_SEND_MESSAGE)) {
        const void* send_msg = methods->GetSendMessage();
        if (send_msg) {
            std::string text;
            google::protobuf::TextFormat::Printer printer;
            printer.SetTruncateStringFieldLongerThan(1024);
            const auto* msg = static_cast<const google::protobuf::Message*>(send_msg);
            // We can't easily check if it's a Message*, so we just try to print it.
            // This is still risky if it's not a Message*, but at least we do it immediately.
            // Actually, we should probably check if it's a known service/method that uses protos.
            if (printer.PrintToString(*msg, &text)) {
                if (incoming_) {
                    response_text_ = text;
                } else {
                    request_text_ = text;
                }
            }
        }
    }

    if (methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::PRE_RECV_MESSAGE) ||
        methods->QueryInterceptionHookPoint(grpc::experimental::InterceptionHookPoints::POST_RECV_MESSAGE)) {
        void* recv_msg = methods->GetRecvMessage();
        if (recv_msg) {
            std::string text;
            google::protobuf::TextFormat::Printer printer;
            printer.SetTruncateStringFieldLongerThan(1024);
            const auto* msg = static_cast<const google::protobuf::Message*>(recv_msg);
            if (printer.PrintToString(*msg, &text)) {
                if (incoming_) {
                    request_text_ = text;
                } else {
                    response_text_ = text;
                }
            }
        }
    }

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
        
        RpcTrace::Get().Record(service_name_, method_name_, status_str, latency_ms, request_text_, response_text_, incoming_);
        Metrics::Get().RecordRpc(service_name_, method_name_, status_str, latency_ms, request_text_, response_text_, incoming_);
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
