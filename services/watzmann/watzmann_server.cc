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

namespace watzdb {

class WatzmannStateMachineProxy : public nuraft::state_machine {
public:
    WatzmannStateMachineProxy(prometheus::Registry* reg) {
        if (reg) {
            auto& family = prometheus::BuildCounter().Name("watzmann_raft_elections_total").Help("Total Watzmann RAFT leadership elections").Register(*reg);
            election_counter_ = &family;
            auto& role_family = prometheus::BuildCounter().Name("watzmann_raft_role_changes_total").Help("Watzmann RAFT role changes").Register(*reg);
            role_change_counter_ = &role_family;
        }
    }
    void set_service(WatzmannServiceImpl* service) { service_ = service; }

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        RaftLogEntry entry;
        if (!entry.ParseFromArray(data.data(), data.size())) return nullptr;
        if (service_) {
            if (entry.type() == RaftLogEntry::REGISTER) {
                service_->ApplyRegister(entry.register_request());
            } else if (entry.type() == RaftLogEntry::REGISTER_WATZUP) {
                service_->ApplyRegisterWatzup(entry.register_watzup_request());
            }
        }
        last_committed_idx_ = log_idx;
        return nullptr;
    }
    nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) override { return nullptr; }
    void rollback(const nuraft::ulong log_idx, nuraft::buffer& data) override {}
    void save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override {}
    bool apply_snapshot(nuraft::snapshot& s) override { return true; }
    int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override { return 0; }
    nuraft::ptr<nuraft::snapshot> last_snapshot() override { return nullptr; }
    nuraft::ulong last_commit_index() override { return last_committed_idx_; }
    void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override {}

private:
    WatzmannServiceImpl* service_ = nullptr;
    std::atomic<uint64_t> last_committed_idx_{0};
    prometheus::Family<prometheus::Counter>* election_counter_{nullptr};
    prometheus::Family<prometheus::Counter>* role_change_counter_{nullptr};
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

    auto sm_proxy = nuraft::cs_new<WatzmannStateMachineProxy>(registry_.get());
    if (config_.raft_endpoint() != "none" && !config_.raft_endpoint().empty()) {
        raft_base_ = std::make_unique<RaftServerBase>(config_.server_id(), config_.raft_endpoint(), sm_proxy, registry_.get(), "Watzmann");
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
            for (int i = 0; i < 10 && running_; ++i) {
                auto channel = grpc::CreateChannel(first_node_rpc, grpc::InsecureChannelCredentials());
                auto stub = Watzmann::NewStub(channel);
                WatzmannJoinClusterRequest req;
                req.set_server_id(config_.server_id());
                req.set_endpoint(config_.raft_endpoint());
                WatzmannJoinClusterResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
                if (stub->JoinCluster(&context, req, &resp).ok() && resp.status().code() == Status::OK) break;
                std::this_thread::sleep_for(std::chrono::seconds(2));
            }
        }).detach();
    }

    grpc_server_->Wait();
}

void WatzmannServer::Stop() {
    if (!running_) return;
    running_ = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    if (raft_base_) raft_base_.reset();
    if (grpc_server_) grpc_server_->Shutdown();
    if (status_server_) status_server_->Stop();
}

} // namespace watzdb
