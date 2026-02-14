#include "watzlet_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"

namespace watzdb {

WatzletServer::WatzletServer(const WatzletConfig& config) : config_(config) {
    LOG(INFO) << "Starting WatzletServer with shard_id=" << config_.shard_id() << " server_id=" << config_.server_id() << " raft_endpoint=" << config_.raft_endpoint();
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc_port());
    sys.AddListeningPort("Web", config_.web_port());
    sys.AddListeningPort("Prometheus", config_.prom_port());
    sys.SetPrometheusPort(config_.prom_port());
    sys.SetDbPath(config_.db_path());
    // Parse port from RAFT endpoint
    size_t colon = config_.raft_endpoint().find(':');
    if (colon != std::string::npos) {
        sys.AddListeningPort("RAFT", std::stoi(config_.raft_endpoint().substr(colon + 1)));
    }

    // Prometheus setup
    exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
    registry_ = std::make_shared<prometheus::Registry>();
    exposer_->RegisterCollectable(registry_);

    Metrics::Get().Initialize(registry_);

    LOG(INFO) << "Opening RocksDB at " << config_.db_path();
    // RocksDB setup
    rocksdb::DB* db_raw;
    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::Status status = rocksdb::DB::Open(options, config_.db_path(), &db_raw);
    if (!status.ok()) {
        LOG(FATAL) << "Failed to open RocksDB: " << status.ToString();
    }
    db_.reset(db_raw);

    LOG(INFO) << "Initializing RAFT for WatzletServer";
    // RAFT initialization
    sys.SetRaftLogPath(absl::StrFormat("raft_log_%d", config_.server_id()));
    sm_ = nuraft::cs_new<WatzdbStateMachine>(db_.get(), registry_.get());
    smgr_ = nuraft::cs_new<WatzdbStateManager>(config_.server_id(), config_.raft_endpoint());

    nuraft::raft_params params;
    params.heart_beat_interval_ = 500;
    params.election_timeout_lower_bound_ = 1000;
    params.election_timeout_upper_bound_ = 2000;

    nuraft::ptr<nuraft::logger> null_logger;
    nuraft::asio_service::options asio_opts;
    asio_opts.thread_pool_size_ = 4;
    asio_opts.worker_start_ = [](uint32_t) {
        // Explicitly do nothing to prevent nuraft from setting high priority
        // which can cause "Fatal glibc error: tpp.c:83"
    };
    asio_opts.worker_stop_ = [](uint32_t) {
    };
    nuraft::ptr<nuraft::asio_service> asio_svc = nuraft::cs_new<nuraft::asio_service>(asio_opts, null_logger);
    
    LOG(INFO) << "Creating RAFT context";
    nuraft::ptr<nuraft::context> ctx = nuraft::cs_new<nuraft::context>(
        (nuraft::ptr<nuraft::state_mgr>&)smgr_,
        (nuraft::ptr<nuraft::state_machine>&)sm_,
        (nuraft::ptr<nuraft::rpc_listener>&)asio_svc,
        (nuraft::ptr<nuraft::logger>&)null_logger,
        (nuraft::ptr<nuraft::rpc_client_factory>&)asio_svc,
        (nuraft::ptr<nuraft::delayed_task_scheduler>&)asio_svc,
        params);

    LOG(INFO) << "Creating RAFT server instance";
    raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx.get());
    LOG(INFO) << "RAFT server created for WatzletServer";

    // Add RAFT participants to SystemInfo
    auto raft_config = smgr_->load_config();
    for (const auto& srv : raft_config->get_servers()) {
        sys.AddRaftParticipant(srv->get_endpoint());
    }

    std::vector<std::string> watzmann_endpoints;
    if (config_.watzmann_endpoints_size() > 0) {
        for (const auto& endpoint : config_.watzmann_endpoints()) {
            watzmann_endpoints.push_back(endpoint);
        }
    } else if (!config_.watzmann_addr().empty()) {
        watzmann_endpoints.push_back(config_.watzmann_addr());
    }

    int num_shards = 5; // Default or from global config
    service_ = std::make_unique<WatzletServiceImpl>(std::move(db_), config_.shard_id(), config_.prefix_len(), num_shards, raft_instance_, watzmann_endpoints);
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    if (config_.heartbeat_interval_sec() > 0) {
        service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    }
    if (!config_.public_addr().empty()) {
        service_->SetPublicAddr(config_.public_addr());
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
    LOG(INFO) << "Watzlet server waiting for RPCs...";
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
