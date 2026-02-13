#include "watzlet_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"

namespace watzdb {

WatzletServer::WatzletServer(const WatzletConfig& config) : config_(config) {
    SystemInfo::Get().AddListeningPort("RPC", config_.rpc_port());
    SystemInfo::Get().AddListeningPort("Web", config_.web_port());
    SystemInfo::Get().AddListeningPort("Prometheus", config_.prom_port());
    // Parse port from RAFT endpoint
    size_t colon = config_.raft_endpoint().find(':');
    if (colon != std::string::npos) {
        SystemInfo::Get().AddListeningPort("RAFT", std::stoi(config_.raft_endpoint().substr(colon + 1)));
    }

    // Prometheus setup
    exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
    registry_ = std::make_shared<prometheus::Registry>();
    exposer_->RegisterCollectable(registry_);

    Metrics::Get().Initialize(registry_);

    // RocksDB setup
    rocksdb::DB* db_raw;
    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::Status status = rocksdb::DB::Open(options, config_.db_path(), &db_raw);
    if (!status.ok()) {
        LOG(FATAL) << "Failed to open RocksDB: " << status.ToString();
    }
    db_.reset(db_raw);

    // RAFT initialization
    sm_ = nuraft::cs_new<WatzdbStateMachine>(db_.get(), registry_.get());
    smgr_ = nuraft::cs_new<WatzdbStateManager>(config_.server_id(), config_.raft_endpoint());

    nuraft::raft_params params;
    params.heart_beat_interval_ = 200;
    params.election_timeout_lower_bound_ = 400;
    params.election_timeout_upper_bound_ = 800;

    nuraft::ptr<nuraft::logger> null_logger;
    nuraft::asio_service::options asio_opts;
    nuraft::ptr<nuraft::asio_service> asio_svc = nuraft::cs_new<nuraft::asio_service>(asio_opts, null_logger);

    nuraft::ptr<nuraft::context> ctx = nuraft::cs_new<nuraft::context>(
        (nuraft::ptr<nuraft::state_mgr>&)smgr_,
        (nuraft::ptr<nuraft::state_machine>&)sm_,
        (nuraft::ptr<nuraft::rpc_listener>&)asio_svc,
        (nuraft::ptr<nuraft::logger>&)null_logger,
        (nuraft::ptr<nuraft::rpc_client_factory>&)asio_svc,
        (nuraft::ptr<nuraft::delayed_task_scheduler>&)asio_svc,
        params);

    raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx.get());

    int num_shards = 5; // Default or from global config
    service_ = std::make_unique<WatzletServiceImpl>(std::move(db_), config_.shard_id(), config_.prefix_len(), num_shards, raft_instance_, config_.watzmann_addr());
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    if (config_.heartbeat_interval_sec() > 0) {
        service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    }

    ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            sm_->on_role_change(nuraft::srv_role::leader);
            service_->TriggerReport();
        } else if (type == nuraft::cb_func::BecomeFollower) {
            sm_->on_role_change(nuraft::srv_role::follower);
            service_->TriggerReport();
        }
        return nuraft::cb_func::Ok;
    });
}

WatzletServer::~WatzletServer() {
    Stop();
}

void WatzletServer::Run() {
    running_ = true;
    
    // Start HTTP server
    http_thread_ = std::thread([this]() {
        http_svr_.Get("/status", [this](const httplib::Request&, httplib::Response& res) {
            res.set_content(StatusPage::GetStatusHtml("Watzlet Status", config_), "text/html");
        });
        http_svr_.Get("/rpc", [this](const httplib::Request&, httplib::Response& res) {
            res.set_content(StatusPage::GetRpcHtml("Watzlet RPCs", Metrics::Get().GetRpcStats(), Metrics::Get().GetLastRequests()), "text/html");
        });
        http_svr_.Get("/", [](const httplib::Request&, httplib::Response& res) {
            res.set_redirect("/status");
        });
        
        LOG(INFO) << "Watzlet HTTP server listening on port " << config_.web_port();
        http_svr_.listen("0.0.0.0", config_.web_port());
    });

    // Metric update thread
    std::thread metric_thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    });
    metric_thread.detach();

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", config_.rpc_port());
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());

    grpc_server_ = builder.BuildAndStart();
    LOG(INFO) << "Watzlet listening on " << server_address;
    grpc_server_->Wait();
}

void WatzletServer::Stop() {
    if (!running_) return;
    running_ = false;
    if (grpc_server_) {
        grpc_server_->Shutdown();
    }
    http_svr_.stop();
    if (http_thread_.joinable()) {
        http_thread_.join();
    }
}

} // namespace watzdb
