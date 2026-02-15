#ifndef WATZDB_WATZMANN_SERVER_H
#define WATZDB_WATZMANN_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include "httplib.h"
#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include "config.pb.h"
#include "watzmann_service.h"
#include "watzmann_raft.h"

namespace watzdb {

class WatzmannServer {
public:
    explicit WatzmannServer(const WatzmannConfig& config);
    ~WatzmannServer();

    void Run();
    void Stop();

private:
    void SetupRoutes();
    void HandleLogs(const httplib::Request& req, httplib::Response& res);
    void StartHttpServer();

    WatzmannConfig config_;
    std::unique_ptr<prometheus::Exposer> exposer_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    nuraft::ptr<WatzmannStateMachine> sm_;
    nuraft::ptr<WatzmannStateManager> smgr_;
    nuraft::ptr<nuraft::raft_server> raft_instance_;
    
    std::unique_ptr<WatzmannServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    nuraft::ptr<nuraft::asio_service> asio_svc_;
    nuraft::ptr<nuraft::context> ctx_;
    
    httplib::Server http_svr_;
    std::thread http_thread_;
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZMANN_SERVER_H
