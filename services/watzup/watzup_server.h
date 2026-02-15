#ifndef WATZDB_WATZUP_SERVER_H
#define WATZDB_WATZUP_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include "httplib.h"
#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include "config.pb.h"
#include "watzup_service.h"

namespace watzdb {

class WatzupServer {
public:
    explicit WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config);
    ~WatzupServer();

    void Run();
    void Stop();

private:
    void SetupRoutes();
    void HandleLogs(const httplib::Request& req, httplib::Response& res);
    void StartHttpServer();

    WatzupConfig config_;
    GlobalConfig global_config_;
    
    std::unique_ptr<prometheus::Exposer> exposer_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<WatzupProxyImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    httplib::Server http_svr_;
    std::thread http_thread_;
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVER_H
