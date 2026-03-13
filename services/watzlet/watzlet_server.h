#ifndef WATZDB_WATZLET_SERVER_H
#define WATZDB_WATZLET_SERVER_H

#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include <thread>
#include "config.pb.h"
#include "watzlet_service.h"
#include "services/common/http/http_server.h"
#include "services/common/log/file_log_sink.h"
#include "services/common/raft/raft_node.h"
#include "rocksdb/db.h"
#include <unordered_map>

namespace watzdb {

class WatzletRaftNode : public raft::RaftNode {
public:
    WatzletRaftNode(const raft::RaftConfig& config, WatzletServiceImpl* service)
        : raft::RaftNode(config), service_(service) {}

    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override;

private:
    WatzletServiceImpl* service_;
};

/**
 * @brief Server class for Watzlet data node.
 * 
 * This class manages the lifecycle of a Watzlet node, including RocksDB
 * initialization, RAFT consensus setup, and gRPC service.
 */
class WatzletServer {
public:
    /**
     * @brief Constructor for WatzletServer.
     * @param config Configuration for this Watzlet node.
     * @param global_config Global cluster configuration.
     */
    explicit WatzletServer(const WatzletConfig& config, const GlobalConfig& global_config);

    /** @brief Destructor for WatzletServer. */
    ~WatzletServer();

    /**
     * @brief Initialize the server components.
     * @return OK status if initialization succeeded, error otherwise.
     */
    absl::Status Initialize();

    /** @brief Run the server and block until shutdown. */
    void Run();

    /** @brief Stop the server and all its components. */
    void Stop();

    /** @brief Check if the server is healthy. */
    bool IsHealthy() const;

    /** @brief Set the directory for logs (access.log). */
    void SetLogDirectory(const std::string& log_dir);

    /** @brief Get the underlying service (for testing). */
    WatzletServiceImpl* GetService() { return service_.get(); }

private:
    WatzletConfig config_;
    GlobalConfig global_config_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<rocksdb::DB> db_;
    std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*> existing_cf_handles_;
    
    std::unique_ptr<WatzletRaftNode> raft_node_;
    std::unique_ptr<WatzletServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<HttpServer> http_server_;
    std::unique_ptr<FileLogSink> rpc_log_sink_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZLET_SERVER_H
