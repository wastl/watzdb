#ifndef WATZDB_SERVICES_COMMON_INTERCEPTOR_RPC_LOG_INTERCEPTOR_H
#define WATZDB_SERVICES_COMMON_INTERCEPTOR_RPC_LOG_INTERCEPTOR_H

#include <grpcpp/support/interceptor.h>
#include <grpcpp/impl/codegen/interceptor_common.h>
#include <string>
#include <chrono>
#include "services/common/log/file_log_sink.h"

namespace watzdb {

class RpcLogInterceptor : public grpc::experimental::Interceptor {
public:
    explicit RpcLogInterceptor(std::string service, std::string method, FileLogSink* sink);

    void Intercept(grpc::experimental::InterceptorBatchMethods* methods) override;

private:
    std::string service_name_;
    std::string method_name_;
    FileLogSink* sink_;
    std::chrono::steady_clock::time_point start_time_;
};

class RpcLogInterceptorFactory : public grpc::experimental::ServerInterceptorFactoryInterface {
public:
    explicit RpcLogInterceptorFactory(FileLogSink* sink) : sink_(sink) {}
    grpc::experimental::Interceptor* CreateServerInterceptor(grpc::experimental::ServerRpcInfo* info) override;

private:
    FileLogSink* sink_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_INTERCEPTOR_RPC_LOG_INTERCEPTOR_H
