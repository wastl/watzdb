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
#include "services/common/raft/raft_common.h"

namespace watzdb {

class WatzletStateMachineProxy : public GenericStateMachine {
public:
    WatzletStateMachineProxy(rocksdb::DB* db, std::shared_ptr<prometheus::Registry> reg) : GenericStateMachine(reg, "Watzlet"), db_(db) {}

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        RaftLogEntry entry;
        if (data.size() == 0) return nullptr;
        if (!entry.ParseFromArray(data.data(), data.size() - 1)) {
            LOG(ERROR) << "Watzlet: Failed to parse RaftLogEntry at index " << log_idx << " from buffer of size " << data.size();
            return nullptr;
        }

        rocksdb::WriteOptions wo;
        rocksdb::Status s;
        switch (entry.type()) {
            case RaftLogEntry::PUT: s = db_->Put(wo, entry.put().key(), entry.put().value()); break;
            case RaftLogEntry::DELETE: s = db_->Delete(wo, entry.delete_().key()); break;
            case RaftLogEntry::DELETE_RANGE: s = db_->DeleteRange(wo, db_->DefaultColumnFamily(), entry.delete_range().start_key(), entry.delete_range().end_key()); break;
            case RaftLogEntry::WRITE_BATCH: {
                rocksdb::WriteBatch batch;
                for (const auto& put : entry.write_batch().puts()) batch.Put(put.key(), put.value());
                for (const auto& del : entry.write_batch().deletes()) batch.Delete(del);
                s = db_->Write(wo, &batch);
                break;
            }
            default: break;
        }
        last_committed_idx_ = log_idx;
        return nullptr;
    }

private:
    rocksdb::DB* db_;
};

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

    auto sm_proxy = nuraft::cs_new<WatzletStateMachineProxy>(db_.get(), registry_);
    if (config_.raft_endpoint() != "none" && !config_.raft_endpoint().empty()) {
        std::string seed_endpoint;
        if (config_.server_id() > 1) {
            size_t colon = config_.raft_endpoint().find(':');
            if (colon != std::string::npos) {
                std::string host = config_.raft_endpoint().substr(0, colon);
                int port = std::stoi(config_.raft_endpoint().substr(colon + 1));
                seed_endpoint = host + ":" + std::to_string(port - (config_.server_id() - 1));
            }
        }
        raft_base_ = std::make_unique<RaftServerBase>(config_.server_id(), config_.raft_endpoint(), sm_proxy, registry_, "Watzlet", seed_endpoint);
    }

    std::shared_ptr<RaftInterface> raft;
    if (raft_base_) raft = std::make_shared<RaftServerWrapper>(raft_base_->GetRaftInstance());

    std::vector<std::string> wm_endpoints;
    if (!config_.watzmann_addr().empty()) {
        std::stringstream ss(config_.watzmann_addr());
        std::string item;
        while (std::getline(ss, item, ',')) wm_endpoints.push_back(item);
    }
    service_ = std::make_unique<WatzletServiceImpl>(std::move(db_), config_.shard_id(), config_.prefix_len(), 5, raft, wm_endpoints, config_.cluster_id());
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    if (config_.heartbeat_interval_sec() > 0) service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    if (!config_.public_addr().empty()) service_->SetPublicAddr(config_.public_addr());

    if (raft_base_) {
        raft_base_->SetRoleChangeCallback([this](nuraft::srv_role) { if (service_) service_->TriggerReport(); });
    }

    status_server_ = std::make_unique<StatusServerBase>("Watzlet Status", config_.web_port(), config_);
    status_server_->AddModule(std::make_shared<SystemStatusModule>(config_));
    if (raft_base_) status_server_->AddModule(std::make_shared<RaftStatusModule>());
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
    
    if (raft_base_) {
        LOG(INFO) << "Shutting down RAFT...";
        raft_base_.reset();
    }
    
    if (status_server_) {
        LOG(INFO) << "Stopping status server...";
        status_server_->Stop();
    }
    LOG(INFO) << "WatzletServer stopped.";
}

} // namespace watzdb
