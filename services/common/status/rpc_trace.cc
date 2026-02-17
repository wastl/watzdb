#include "services/common/status/rpc_trace.h"

#include <chrono>
#include <ctime>
#include <google/protobuf/text_format.h>

namespace watzdb {

RpcTrace& RpcTrace::Get() {
    static RpcTrace instance;
    return instance;
}

void RpcTrace::Record(const std::string& service,
                      const std::string& method,
                      const std::string& status,
                      double latency_ms,
                      const google::protobuf::Message* request,
                      const google::protobuf::Message* response,
                      bool incoming) {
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

    if (request) {
        try {
            google::protobuf::TextFormat::Printer printer;
            printer.SetSingleLineMode(true);
            if (!printer.PrintToString(*request, &info.request_text)) {
                info.request_text = "[Failed to serialize request to text]";
            }
        } catch (...) {
            info.request_text = "[Exception during serialization]";
        }
    }
    if (response) {
        try {
            google::protobuf::TextFormat::Printer printer;
            printer.SetSingleLineMode(true);
            if (!printer.PrintToString(*response, &info.response_text)) {
                info.response_text = "[Failed to serialize response to text]";
            }
        } catch (...) {
            info.response_text = "[Exception during serialization]";
        }
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& ms = stats_[{service, method}];
        ms.calls++;
        if (status != "OK") ms.errors++;
        ms.total_latency_ms += latency_ms;

        if (incoming) {
            incoming_requests_.push_front(info);
            if (incoming_requests_.size() > 20) incoming_requests_.pop_back();
        } else {
            outgoing_requests_.push_front(info);
            if (outgoing_requests_.size() > 20) outgoing_requests_.pop_back();
        }
    }
}

std::vector<RpcStats> RpcTrace::GetRpcStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<RpcStats> out;
    out.reserve(stats_.size());
    for (const auto& [key, ms] : stats_) {
        double avg = ms.calls > 0 ? (ms.total_latency_ms / ms.calls) : 0.0;
        out.push_back({key.first, key.second, ms.calls, ms.errors, avg});
    }
    return out;
}

std::vector<RpcRequestInfo> RpcTrace::GetIncomingRequests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::vector<RpcRequestInfo>(incoming_requests_.begin(), incoming_requests_.end());
}

std::vector<RpcRequestInfo> RpcTrace::GetOutgoingRequests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::vector<RpcRequestInfo>(outgoing_requests_.begin(), outgoing_requests_.end());
}

} // namespace watzdb
