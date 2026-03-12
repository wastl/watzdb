#ifndef WATZDB_WATZMANN_SERVER_H
#define WATZDB_WATZMANN_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include "config.pb.h"
#include "watzmann_service.h"
#include "services/common/http/http_server.h"
#include "services/common/log/file_log_sink.h"
#include "services/common/raft/raft_node.h"

namespace watzdb {

class WatzmannRaftNode : public raft::RaftNode {
public:
    WatzmannRaftNode(const raft::RaftConfig& config, WatzmannServiceImpl* service)
        : raft::RaftNode(config), service_(service) {}

    std::string SerializeSnapshot() override {
        if (!service_) return std::string();
        return service_->ExportSnapshot();
    }

    absl::Status ApplySnapshot(const std::string& snapshot_bytes, uint64_t /*last_idx*/, uint64_t /*last_term*/) override {
        if (!service_) return absl::FailedPreconditionError("Service not set");
        service_->ImportSnapshot(snapshot_bytes);
        return absl::OkStatus();
    }

    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override {
        if (!service_) return absl::FailedPreconditionError("Service not set");

        if (entry.type() == RaftAppLogEntry::REGISTER_WATZLET) {
            service_->ApplyRegister(entry.register_watzlet_request());
        } else if (entry.type() == RaftAppLogEntry::UNREGISTER_WATZLET) {
            service_->ApplyUnregister(entry.unregister_watzlet_request());
        } else if (entry.type() == RaftAppLogEntry::REGISTER_WATZUP) {
            service_->ApplyRegisterWatzup(entry.register_watzup_request());
        } else if (entry.type() == RaftAppLogEntry::UNREGISTER_WATZUP) {
            service_->ApplyUnregisterWatzup(entry.unregister_watzup_request());
        } else {
            return absl::InvalidArgumentError("Unknown commit type");
        }
        return absl::OkStatus();
    }

private:
    WatzmannServiceImpl* service_;
};

/**
 * @brief Server class for Watzmann control plane.
 * 
 * This class manages the lifecycle of the Watzmann service, including
 * gRPC server initialization, RAFT node setup, and status server.
 */
class WatzmannServer {
public:
    /**
     * @brief Constructor for WatzmannServer.
     * @param config Configuration for this Watzmann instance.
     * @param global_config Global cluster configuration.
     */
    explicit WatzmannServer(const WatzmannConfig& config, const GlobalConfig& global_config);

    /** @brief Destructor for WatzmannServer. */
    ~WatzmannServer();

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
    WatzmannServiceImpl* GetService() { return service_.get(); }

private:
    void StartHttpServer();

    WatzmannConfig config_;
    GlobalConfig global_config_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<WatzmannRaftNode> raft_node_;
    
    std::unique_ptr<WatzmannServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<HttpServer> http_server_;
    std::unique_ptr<FileLogSink> rpc_log_sink_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZMANN_SERVER_H
