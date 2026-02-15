#include "watzlet_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"
#include "services/common/absl_nuraft_logger.h"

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
    if (config_.prom_port() > 0) {
        try {
            exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
            registry_ = std::make_shared<prometheus::Registry>();
            exposer_->RegisterCollectable(registry_);
            Metrics::Get().Initialize(registry_);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to start Prometheus Exposer on port " << config_.prom_port() << ": " << e.what();
        }
    }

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

    if (config_.raft_endpoint() == "none" || config_.raft_endpoint().empty()) {
        LOG(INFO) << "RAFT disabled for WatzletServer";
    } else {
        LOG(INFO) << "Initializing RAFT for WatzletServer";
        // RAFT initialization
        sys.SetRaftLogPath(absl::StrFormat("raft_log_%d", config_.server_id()));
        sm_ = nuraft::cs_new<WatzdbStateMachine>(db_.get(), registry_.get());
        smgr_ = nuraft::cs_new<WatzdbStateManager>(config_.server_id(), config_.raft_endpoint());

        nuraft::raft_params params;
        params.heart_beat_interval_ = 500;
        params.election_timeout_lower_bound_ = 1000;
        params.election_timeout_upper_bound_ = 2000;

        nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>();
        nuraft::asio_service::options asio_opts;
        asio_opts.thread_pool_size_ = 1;
        asio_opts.worker_start_ = [](uint32_t) {
            // Explicitly do nothing to prevent nuraft from setting high priority
            // which can cause "Fatal glibc error: tpp.c:83"
#ifdef __linux__
            cpu_set_t cpuset;
            CPU_ZERO(&cpuset);
            for (int i = 0; i < std::thread::hardware_concurrency(); ++i) {
                CPU_SET(i, &cpuset);
            }
            pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#endif
        };
        asio_opts.worker_stop_ = [](uint32_t) {
        };
        asio_svc_ = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);
        
        LOG(INFO) << "Creating RAFT context";
        ctx_ = nuraft::cs_new<nuraft::context>(
            (nuraft::ptr<nuraft::state_mgr>&)smgr_,
            (nuraft::ptr<nuraft::state_machine>&)sm_,
            (nuraft::ptr<nuraft::rpc_listener>&)asio_svc_,
            (nuraft::ptr<nuraft::logger>&)logger,
            (nuraft::ptr<nuraft::rpc_client_factory>&)asio_svc_,
            (nuraft::ptr<nuraft::delayed_task_scheduler>&)asio_svc_,
            params);

        LOG(INFO) << "Creating RAFT server instance";
        raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx_.get());
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        LOG(INFO) << "RAFT server created for WatzletServer";

        // Add RAFT participants to SystemInfo
        auto raft_config = smgr_->load_config();
        for (const auto& srv : raft_config->get_servers()) {
            std::string raft_addr = srv->get_endpoint();
            std::string web_url = "";
            // If it's our own endpoint, we know our web port
            if (raft_addr == config_.raft_endpoint()) {
                web_url = absl::StrFormat("http://localhost:%d/status", config_.web_port());
            }
            sys.AddRaftParticipant(raft_addr, web_url);
        }

        std::vector<std::string> wm_endpoints;
        if (!config_.watzmann_addr().empty()) {
            std::stringstream ss(config_.watzmann_addr());
            std::string item;
            while (std::getline(ss, item, ',')) {
                wm_endpoints.push_back(item);
            }
        }
        service_ = std::make_unique<WatzletServiceImpl>(std::move(db_), config_.shard_id(), config_.prefix_len(), 5, std::make_shared<RaftServerWrapper>(raft_instance_), wm_endpoints, config_.cluster_id());
        service_->SetRpcPort(config_.rpc_port());
        service_->SetWebPort(config_.web_port());
        service_->SetPromPort(config_.prom_port());
        if (config_.heartbeat_interval_sec() > 0) {
            service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
        }
        if (!config_.public_addr().empty()) {
            service_->SetPublicAddr(config_.public_addr());
        }

        ctx_->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
            if (!sm_) return nuraft::cb_func::Ok;
            if (type == nuraft::cb_func::BecomeLeader) {
                sm_->on_role_change(nuraft::srv_role::leader);
                if (service_) service_->TriggerReport();
            } else if (type == nuraft::cb_func::BecomeFollower) {
                sm_->on_role_change(nuraft::srv_role::follower);
                if (service_) service_->TriggerReport();
            }

            if (raft_instance_ && running_.load()) {
                auto leader_id = raft_instance_->get_leader();
                auto config = smgr_ ? smgr_->load_config() : nullptr;
                if (config) {
                    for (auto& srv : config->get_servers()) {
                        SystemInfo::Get().AddRaftParticipant(srv->get_endpoint());
                        if (srv->get_id() == leader_id) {
                            SystemInfo::Get().SetRaftLeader(srv->get_endpoint());
                        }
                    }
                }
            }
            return nuraft::cb_func::Ok;
        });
    }
}

WatzletServer::~WatzletServer() {
    Stop();
}

void WatzletServer::SetupRoutes() {
    http_svr_.Get("/status", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetStatusHtml("Watzlet Status", config_), "text/html");
    });
    http_svr_.Get("/rpc", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetRpcHtml("Watzlet RPCs", Metrics::Get().GetRpcStats(), Metrics::Get().GetLastRequests()), "text/html");
    });
    http_svr_.Get("/logs", [this](const httplib::Request& req, httplib::Response& res) {
        HandleLogs(req, res);
    });
    http_svr_.Get("/", [](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });
}

void WatzletServer::HandleLogs(const httplib::Request&, httplib::Response& res) {
    auto log_file = SystemInfo::Get().GetLogFile();
    if (log_file.empty()) {
        res.set_content("Log file not configured", "text/plain");
        return;
    }
    std::ifstream ifs(log_file);
    if (!ifs.is_open()) {
        res.set_content("Could not open log file: " + log_file, "text/plain");
        return;
    }
    std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
    res.set_content(StatusPage::GetLogsHtml("Watzlet Logs", content), "text/html");
}

void WatzletServer::Run() {
    running_ = true;
    SetupRoutes();
    
    // Start HTTP server
    http_thread_ = std::thread([this]() {
        LOG(INFO) << "Watzlet (HTTP) listening on port " << config_.web_port();
        try {
            if (!http_svr_.listen("0.0.0.0", config_.web_port())) {
                LOG(ERROR) << "Failed to start HTTP server on port " << config_.web_port();
            }
        } catch (...) {
            LOG(ERROR) << "Exception in HTTP server listen";
        }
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
    if (raft_instance_) {
        raft_instance_->shutdown();
    }
    if (grpc_server_) {
        grpc_server_->Shutdown();
    }
    http_svr_.stop();
    if (http_thread_.joinable()) {
        http_thread_.join();
    }
}

} // namespace watzdb
