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
#include "services/common/raft/raft_node.h"
#include "services/common/config/config_utils.h"

namespace watzdb {

WatzmannServer::WatzmannServer(const WatzmannConfig& config, const GlobalConfig& global_config) 
    : config_(config), global_config_(global_config) {}

absl::Status WatzmannServer::Initialize() {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc().port());
    sys.AddListeningPort("Web", config_.web().port());
    sys.AddListeningPort("Prometheus", config_.prometheus().port());
    sys.SetPrometheusPort(config_.prometheus().port());

    if (config_.prometheus().port() > 0) {
        try {
            exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prometheus().port()));
            registry_ = std::make_shared<prometheus::Registry>();
            exposer_->RegisterCollectable(registry_);
            Metrics::Get().Initialize(registry_);
        } catch (...) {
            LOG(WARNING) << "Failed to initialize Prometheus exposer";
        }
    }

    // Default to first cluster for prefix_len and shard count if multiple clusters exist
    int32_t prefix_len = global_config_.prefix_len();
    
    // Find our cluster
    int32_t cluster_idx = -1;
    int32_t task_idx = -1;
    for (int i = 0; i < global_config_.clusters_size(); ++i) {
        for (int j = 0; j < global_config_.clusters(i).watzmann_size(); ++j) {
            const auto& w = global_config_.clusters(i).watzmann(j);
            if (w.rpc().port() == config_.rpc().port()) {
                cluster_idx = i;
                task_idx = j;
                break;
            }
        }
        if (cluster_idx != -1) break;
    }

    if (cluster_idx == -1) {
        return absl::NotFoundError("Could not find this Watzmann configuration in global config");
    }

    const auto& cluster = global_config_.clusters(cluster_idx);
    int32_t num_shards = cluster.watzlet_size();
    service_ = std::make_unique<WatzmannServiceImpl>(prefix_len, num_shards);

    if (config_.has_raft() && !config_.raft().raft_endpoint().empty()) {
        raft::RaftConfig raft_cfg;
        raft_cfg.node_id = task_idx + 1; // 1-based
        raft_cfg.endpoint = config_.raft().raft_endpoint();
        raft_cfg.registry = registry_;
        raft_cfg.log_name = absl::StrFormat("Watzmann_C%d_T%d", cluster_idx, task_idx);
        raft_cfg.log_path = config_.raft().log_path();
        
        if (config_.raft().heartbeat_interval_ms() > 0) raft_cfg.heartbeat_interval_ms = config_.raft().heartbeat_interval_ms();
        if (config_.raft().election_timeout_lower_ms() > 0) raft_cfg.election_timeout_lower_ms = config_.raft().election_timeout_lower_ms();
        if (config_.raft().election_timeout_upper_ms() > 0) raft_cfg.election_timeout_upper_ms = config_.raft().election_timeout_upper_ms();
        if (config_.raft().snapshot_threshold() > 0) raft_cfg.snapshot_threshold = config_.raft().snapshot_threshold();
        raft_cfg.auto_forwarding = config_.raft().auto_forwarding();
        raft_cfg.log_mode = config_.raft().log_mode() == watzdb::RaftConfig_LogMode_DISK ? raft::LogMode::DISK : raft::LogMode::MEMORY;

        if (raft_cfg.node_id > 1) {
            size_t colon = config_.raft().raft_endpoint().find(':');
            if (colon != std::string::npos) {
                std::string host = config_.raft().raft_endpoint().substr(0, colon);
                int port = std::stoi(config_.raft().raft_endpoint().substr(colon + 1));
                raft_cfg.seed_endpoint = host + ":" + std::to_string(port - (raft_cfg.node_id - 1));
            }
        }
        raft_node_ = std::make_unique<WatzmannRaftNode>(raft_cfg, service_.get());
        service_->SetRaftNode(raft_node_.get());
        auto status = raft_node_->Initialize();
        if (!status.ok()) {
            LOG(ERROR) << "Failed to initialize RaftNode: " << status.message();
            return status;
        }
    }

    status_server_ = std::make_unique<StatusServerBase>("Watzmann Status", config_.web().port(), config_);
    status_server_->AddModule(std::make_shared<SystemStatusModule>(config_));
    status_server_->AddModule(std::make_shared<ClusterStatusModule>(service_.get()));
    if (raft_node_) {
        status_server_->AddModule(std::make_shared<RaftStatusModule>());
    }
    status_server_->AddModule(std::make_shared<RpcStatusModule>());
    status_server_->AddModule(std::make_shared<LogStatusModule>());

    return absl::OkStatus();
}

WatzmannServer::~WatzmannServer() {
    Stop();
}

void WatzmannServer::Run() {
    running_ = true;
    status_server_->Start();

    std::thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }).detach();

    grpc::ServerBuilder builder;
    builder.AddListeningPort(absl::StrFormat("0.0.0.0:%d", config_.rpc().port()), grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());
    grpc_server_ = builder.BuildAndStart();

    if (config_.has_raft() && raft_node_ && raft_node_->GetConfig().node_id > 1) {
        std::thread([this]() {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            int32_t node_id = raft_node_->GetConfig().node_id;
            std::string first_node_rpc = absl::StrFormat("localhost:%d", config_.rpc().port() - (node_id - 1));
            LOG(INFO) << "Watzmann " << node_id << " attempting to join cluster via " << first_node_rpc;
            for (int i = 0; i < 10 && running_; ++i) {
                auto channel = grpc::CreateChannel(first_node_rpc, grpc::InsecureChannelCredentials());
                auto stub = Watzmann::NewStub(channel);
                WatzmannJoinClusterRequest req;
                req.set_server_id(node_id);
                req.set_endpoint(config_.raft().raft_endpoint());
                WatzmannJoinClusterResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
                auto status = stub->JoinCluster(&context, req, &resp);
                if (status.ok() && resp.status().code() == Status::OK) {
                    LOG(INFO) << "Watzmann " << node_id << " successfully joined cluster";
                    break;
                }
                LOG(WARNING) << "Watzmann " << node_id << " failed to join cluster (attempt " << i+1 << "): " 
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
    
    if (raft_node_) {
        LOG(INFO) << "Shutting down RAFT...";
        raft_node_.reset();
    }
    
    if (status_server_) {
        LOG(INFO) << "Stopping status server...";
        status_server_->Stop();
    }
    LOG(INFO) << "WatzmannServer stopped.";
}

} // namespace watzdb
