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
#include "services/common/status/status_base.h"
#include "services/common/raft/raft_common.h"
#include "rocksdb/db.h"

namespace watzdb {

class WatzletServer {
public:
    explicit WatzletServer(const WatzletConfig& config);
    ~WatzletServer();

    void Run();
    void Stop();

private:
    WatzletConfig config_;
    std::unique_ptr<prometheus::Exposer> exposer_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<rocksdb::DB> db_;
    
    std::unique_ptr<RaftServerBase> raft_base_;
    std::unique_ptr<WatzletServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<StatusServerBase> status_server_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZLET_SERVER_H
