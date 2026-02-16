#include "watzmann_server.h"
#include <fstream>
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <chrono>
#include "raft.pb.h"
#include "services/common/system_info.h"
#include "services/common/metrics.h"
#include "services/common/status/system_module.h"
#include "services/common/status/raft_module.h"
#include "services/common/status/cluster_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"
#include "services/common/raft/raft_common.h"

namespace watzdb {

class WatzmannStateMachineProxy : public GenericStateMachine {
public:
    WatzmannStateMachineProxy(std::shared_ptr<prometheus::Registry> reg) : GenericStateMachine(reg, "Watzmann") {}
    void set_service(WatzmannServiceImpl* service) { service_ = service; }

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        RaftLogEntry entry;
        if (data.size() == 0) return nullptr;
        
        if (!entry.ParseFromArray(data.data(), data.size() - 1)) {
            LOG(ERROR) << "Watzmann: Failed to parse RaftLogEntry at index " << log_idx << " from buffer of size " << data.size();
            return nullptr;
        }

        if (service_) {
            if (entry.type() == RaftLogEntry::REGISTER) {
                service_->ApplyRegister(entry.register_request());
            } else if (entry.type() == RaftLogEntry::REGISTER_WATZUP) {
                service_->ApplyRegisterWatzup(entry.register_watzup_request());
            } else {
                LOG(WARNING) << "Watzmann: Unknown commit type: " << entry.type();
            }
        } else {
            LOG(WARNING) << "Watzmann: No service registered, dropping commit";
        }
        last_committed_idx_ = log_idx;
        return nullptr;
    }

private:
    WatzmannServiceImpl* service_ = nullptr;
};

WatzmannServer::WatzmannServer(const WatzmannConfig& config) : config_(config) {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc_port());
    sys.AddListeningPort("Web", config_.web_port());
    sys.AddListeningPort("Prometheus", config_.prom_port());
    sys.SetPrometheusPort(config_.prom_port());

    if (config_.prom_port() > 0) {
        try {
            exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
            registry_ = std::make_shared<prometheus::Registry>();
            exposer_->RegisterCollectable(registry_);
            Metrics::Get().Initialize(registry_);
        } catch (...) {}
    }

    auto sm_proxy = nuraft::cs_new<WatzmannStateMachineProxy>(registry_);
    if (config_.raft_endpoint() != "none" && !config_.raft_endpoint().empty()) {
        std::string seed_endpoint;
        if (config_.server_id() > 1) {
            // Assume node 1 is at the same host but base raft port
            // In launch_cluster.sh, node i raft port is 6100 + CLUSTER_ID*10 + i
            // So node 1 is raft_port - (server_id - 1)
            size_t colon = config_.raft_endpoint().find(':');
            if (colon != std::string::npos) {
                std::string host = config_.raft_endpoint().substr(0, colon);
                int port = std::stoi(config_.raft_endpoint().substr(colon + 1));
                seed_endpoint = host + ":" + std::to_string(port - (config_.server_id() - 1));
            }
        }
        raft_base_ = std::make_unique<RaftServerBase>(config_.server_id(), config_.raft_endpoint(), sm_proxy, registry_, "Watzmann", seed_endpoint);
    }

    std::shared_ptr<RaftInterface> raft;
    if (raft_base_) {
        raft = std::make_shared<RaftServerWrapper>(raft_base_->GetRaftInstance());
    }
    service_ = std::make_unique<WatzmannServiceImpl>(config_.prefix_len(), 5, raft);
    sm_proxy->set_service(service_.get());

    status_server_ = std::make_unique<StatusServerBase>("Watzmann Status", config_.web_port(), config_);
    status_server_->AddModule(std::make_shared<SystemStatusModule>(config_));
    status_server_->AddModule(std::make_shared<ClusterStatusModule>(service_.get()));
    if (raft_base_) {
        status_server_->AddModule(std::make_shared<RaftStatusModule>());
    }
    status_server_->AddModule(std::make_shared<RpcStatusModule>());
    status_server_->AddModule(std::make_shared<LogStatusModule>());
}

WatzmannServer::~WatzmannServer() {
    // Explicitly call Stop to ensure cleanup happens before destruction
    Stop();
}

void WatzmannServer::Run() {
    running_ = true;
    status_server_->Start();

    std::thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            if (raft_base_) raft_base_->UpdateStatus();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }).detach();

    grpc::ServerBuilder builder;
    builder.AddListeningPort(absl::StrFormat("0.0.0.0:%d", config_.rpc_port()), grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());
    grpc_server_ = builder.BuildAndStart();

    if (config_.server_id() > 1 && raft_base_) {
        std::thread([this]() {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            std::string first_node_rpc = absl::StrFormat("localhost:%d", config_.rpc_port() - (config_.server_id() - 1));
            LOG(INFO) << "Watzmann " << config_.server_id() << " attempting to join cluster via " << first_node_rpc;
            for (int i = 0; i < 10 && running_; ++i) {
                auto channel = grpc::CreateChannel(first_node_rpc, grpc::InsecureChannelCredentials());
                auto stub = Watzmann::NewStub(channel);
                WatzmannJoinClusterRequest req;
                req.set_server_id(config_.server_id());
                req.set_endpoint(config_.raft_endpoint());
                WatzmannJoinClusterResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
                auto status = stub->JoinCluster(&context, req, &resp);
                if (status.ok() && resp.status().code() == Status::OK) {
                    LOG(INFO) << "Watzmann " << config_.server_id() << " successfully joined cluster";
                    break;
                }
                LOG(WARNING) << "Watzmann " << config_.server_id() << " failed to join cluster (attempt " << i+1 << "): " 
                             << (status.ok() ? resp.status().message() : status.error_message());
                std::this_thread::sleep_for(std::chrono::seconds(2));
            }
        }).detach();
    }

    grpc_server_->Wait();
}

void WatzmannServer::Stop() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) return;
    
    LOG(INFO) << "WatzmannServer stopping...";
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    
    if (exposer_) {
        LOG(INFO) << "Shutting down Prometheus exposer...";
        exposer_.reset();
    }

    if (grpc_server_) {
        LOG(INFO) << "Shutting down gRPC server...";
        grpc_server_->Shutdown();
    }
    
    if (raft_base_) {
        LOG(INFO) << "Shutting down RAFT...";
        raft_base_.reset();
    }
    
    if (status_server_) {
        LOG(INFO) << "Stopping status server...";
        status_server_->Stop();
    }
    LOG(INFO) << "WatzmannServer stopped.";
}

} // namespace watzdb
