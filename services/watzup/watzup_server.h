#ifndef WATZDB_WATZUP_SERVER_H
#define WATZDB_WATZUP_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include "config.pb.h"
#include "watzup_service.h"
#include "services/common/http/http_server.h"
#include "services/common/log/file_log_sink.h"
#include "services/watzup/watzup_raft_node.h"
#include "services/common/raft/raft_node.h"
#include "services/common/status/raft_module.h"

namespace watzdb {

/**
 * @brief Server class for Watzup proxy node.
 * 
 * This class manages the lifecycle of a Watzup proxy, including gRPC
 * server initialization and status reporting.
 */
class WatzupServer {
public:
    /**
     * @brief Constructor for WatzupServer.
     * @param config Configuration for this Watzup proxy.
     * @param global_config Global cluster configuration.
     */
    explicit WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config);

    /** @brief Destructor for WatzupServer. */
    ~WatzupServer();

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

private:
    WatzupConfig config_;
    GlobalConfig global_config_;
    
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<WatzupProxyImpl> service_;
    std::unique_ptr<WatzupRaftNode> raft_node_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<HttpServer> http_server_;
    std::unique_ptr<FileLogSink> rpc_log_sink_;
    std::shared_ptr<class WatzupRestService> rest_service_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVER_H
