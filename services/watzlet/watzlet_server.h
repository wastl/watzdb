#ifndef WATZDB_WATZLET_SERVER_H
#define WATZDB_WATZLET_SERVER_H

#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include "httplib.h"
#include <thread>
#include "config.pb.h"
#include "watzlet_service.h"
#include "services/watzlet/raft_stuff.h"
#include "rocksdb/db.h"

namespace watzdb {

class WatzletServer {
public:
    explicit WatzletServer(const WatzletConfig& config);
    ~WatzletServer();

    void Run();
    void Stop();

private:
    void SetupRoutes();
    void HandleLogs(const httplib::Request& req, httplib::Response& res);
    WatzletConfig config_;
    std::unique_ptr<prometheus::Exposer> exposer_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<rocksdb::DB> db_;
    
    nuraft::ptr<WatzdbStateMachine> sm_;
    nuraft::ptr<WatzdbStateManager> smgr_;
    nuraft::ptr<nuraft::raft_server> raft_instance_;
    
    std::unique_ptr<WatzletServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    nuraft::ptr<nuraft::asio_service> asio_svc_;
    nuraft::ptr<nuraft::context> ctx_;
    
    httplib::Server http_svr_;
    std::thread http_thread_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZLET_SERVER_H
