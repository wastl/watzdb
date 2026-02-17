#ifndef WATZDB_WATZUP_SERVER_H
#define WATZDB_WATZUP_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include "config.pb.h"
#include "watzup_service.h"
#include "services/common/status/status_base.h"

namespace watzdb {

class WatzupServer {
public:
    explicit WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config);
    ~WatzupServer();

    absl::Status Initialize();

    void Run();
    void Stop();

private:
    WatzupConfig config_;
    GlobalConfig global_config_;
    
    std::unique_ptr<prometheus::Exposer> exposer_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<WatzupProxyImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<StatusServerBase> status_server_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVER_H
