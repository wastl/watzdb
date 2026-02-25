#ifndef WATZDB_SERVICES_COMMON_INTERCEPTOR_INTERCEPTOR_H
#define WATZDB_SERVICES_COMMON_INTERCEPTOR_INTERCEPTOR_H

#include <grpcpp/support/interceptor.h>
#include <grpcpp/impl/codegen/interceptor_common.h>
#include <string>
#include <chrono>

namespace google { namespace protobuf { class Message; } }

namespace watzdb {

class TracingInterceptor : public grpc::experimental::Interceptor {
public:
    explicit TracingInterceptor(const std::string& service, const std::string& method, bool incoming);

    void Intercept(grpc::experimental::InterceptorBatchMethods* methods) override;

private:
    bool incoming_;
    std::string service_name_;
    std::string method_name_;
    std::chrono::steady_clock::time_point start_time_;
    const google::protobuf::Message* request_ptr_ = nullptr;
    const google::protobuf::Message* response_ptr_ = nullptr;
};

class TracingInterceptorFactory : public grpc::experimental::ServerInterceptorFactoryInterface {
public:
    grpc::experimental::Interceptor* CreateServerInterceptor(grpc::experimental::ServerRpcInfo* info) override;
};

class ClientTracingInterceptorFactory : public grpc::experimental::ClientInterceptorFactoryInterface {
public:
    grpc::experimental::Interceptor* CreateClientInterceptor(grpc::experimental::ClientRpcInfo* info) override;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_INTERCEPTOR_INTERCEPTOR_H
