#include "watzlet_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "raft.pb.h"
#include "services/common/system_info.h"
#include "services/common/metrics.h"
#include "services/common/status/system_module.h"
#include "services/common/status/raft_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"
#include "services/common/raft/raft_node.h"

namespace watzdb {

WatzletServer::WatzletServer(const WatzletConfig& config) : config_(config) {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc_port());
    sys.AddListeningPort("Web", config_.web_port());
    sys.AddListeningPort("Prometheus", config_.prom_port());
    sys.SetPrometheusPort(config_.prom_port());
    sys.SetDbPath(config_.db_path());

    if (config_.prom_port() > 0) {
        try {
            exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
            registry_ = std::make_shared<prometheus::Registry>();
            exposer_->RegisterCollectable(registry_);
            Metrics::Get().Initialize(registry_);
        } catch (...) {}
    }

    rocksdb::DB* db_raw;
    rocksdb::Options options;
    options.create_if_missing = true;
    if (!rocksdb::DB::Open(options, config_.db_path(), &db_raw).ok()) LOG(FATAL) << "Failed to open RocksDB";
    db_.reset(db_raw);

    std::vector<std::string> wm_endpoints;
    if (!config_.watzmann_addr().empty()) {
        std::stringstream ss(config_.watzmann_addr());
        std::string item;
        while (std::getline(ss, item, ',')) wm_endpoints.push_back(item);
    }
    
    service_ = std::make_unique<WatzletServiceImpl>(std::move(db_), config_.shard_id(), config_.prefix_len(), 5, wm_endpoints, config_.cluster_id());
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    if (config_.heartbeat_interval_sec() > 0) service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    if (!config_.public_addr().empty()) service_->SetPublicAddr(config_.public_addr());

    if (config_.raft_endpoint() != "none" && !config_.raft_endpoint().empty()) {
        raft::RaftConfig raft_cfg;
        raft_cfg.node_id = config_.server_id();
        raft_cfg.endpoint = config_.raft_endpoint();
        raft_cfg.registry = registry_;
        raft_cfg.log_name = "Watzlet";

        if (config_.server_id() > 1) {
            size_t colon = config_.raft_endpoint().find(':');
            if (colon != std::string::npos) {
                std::string host = config_.raft_endpoint().substr(0, colon);
                int port = std::stoi(config_.raft_endpoint().substr(colon + 1));
                raft_cfg.seed_endpoint = host + ":" + std::to_string(port - (config_.server_id() - 1));
            }
        }
        raft_node_ = std::make_unique<WatzletRaftNode>(raft_cfg, service_->GetDb());
        service_->SetRaftNode(raft_node_.get());
        raft_node_->Initialize();
    }

    status_server_ = std::make_unique<StatusServerBase>("Watzlet Status", config_.web_port(), config_);
    status_server_->AddModule(std::make_shared<SystemStatusModule>(config_));
    if (raft_node_) status_server_->AddModule(std::make_shared<RaftStatusModule>());
    status_server_->AddModule(std::make_shared<RpcStatusModule>());
    status_server_->AddModule(std::make_shared<LogStatusModule>());
}

WatzletServer::~WatzletServer() {
    Stop();
}

void WatzletServer::Run() {
    running_ = true;
    status_server_->Start();

    std::thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }).detach();

    grpc::ServerBuilder builder;
    builder.AddListeningPort(absl::StrFormat("0.0.0.0:%d", config_.rpc_port()), grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());
    grpc_server_ = builder.BuildAndStart();

    if (config_.server_id() > 1 && raft_node_) {
        std::thread([this]() {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            std::string first_node_rpc = absl::StrFormat("localhost:%d", config_.rpc_port() - (config_.server_id() - 1));
            for (int i = 0; i < 10 && running_; ++i) {
                auto channel = grpc::CreateChannel(first_node_rpc, grpc::InsecureChannelCredentials());
                auto stub = Watzlet::NewStub(channel);
                JoinClusterRequest req;
                req.set_server_id(config_.server_id());
                req.set_endpoint(config_.raft_endpoint());
                JoinClusterResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
                if (stub->JoinCluster(&context, req, &resp).ok() && resp.status().code() == Status::OK) break;
                std::this_thread::sleep_for(std::chrono::seconds(2));
            }
        }).detach();
    }

    grpc_server_->Wait();
}

void WatzletServer::Stop() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) return;
    
    LOG(INFO) << "WatzletServer stopping...";
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    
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
    LOG(INFO) << "WatzletServer stopped.";
}

} // namespace watzdb
