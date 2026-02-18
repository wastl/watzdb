#ifndef WATZDB_WATZMANN_SERVER_H
#define WATZDB_WATZMANN_SERVER_H

#include <memory>
#include <string>
#include <thread>
#include <grpcpp/grpcpp.h>
#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include "config.pb.h"
#include "watzmann_service.h"
#include "services/common/status/status_base.h"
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

    absl::Status ApplyEntry(const RaftLogEntry& entry) override {
        if (!service_) return absl::FailedPreconditionError("Service not set");

        if (entry.type() == RaftLogEntry::REGISTER) {
            service_->ApplyRegister(entry.register_request());
        } else if (entry.type() == RaftLogEntry::REGISTER_WATZUP) {
            service_->ApplyRegisterWatzup(entry.register_watzup_request());
        } else {
            return absl::InvalidArgumentError("Unknown commit type");
        }
        return absl::OkStatus();
    }

private:
    WatzmannServiceImpl* service_;
};

class WatzmannServer {
public:
    explicit WatzmannServer(const WatzmannConfig& config, const GlobalConfig& global_config);
    ~WatzmannServer();

    absl::Status Initialize();

    void Run();
    void Stop();

private:
    void StartHttpServer();

    WatzmannConfig config_;
    GlobalConfig global_config_;
    std::shared_ptr<prometheus::Registry> registry_;
    std::unique_ptr<prometheus::Exposer> exposer_;
    
    std::unique_ptr<WatzmannRaftNode> raft_node_;
    
    std::unique_ptr<WatzmannServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<StatusServerBase> status_server_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZMANN_SERVER_H
