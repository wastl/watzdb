#include "watzmann_server.h"
#include <fstream>
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <chrono>
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"
#include "services/common/absl_nuraft_logger.h"

namespace watzdb {

WatzmannServer::WatzmannServer(const WatzmannConfig& config) : config_(config) {
    LOG(INFO) << "Starting WatzmannServer with server_id=" << config_.server_id() << " raft_endpoint=" << config_.raft_endpoint();
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc_port());
    sys.AddListeningPort("Web", config_.web_port());
    sys.AddListeningPort("Prometheus", config_.prom_port());
    sys.SetPrometheusPort(config_.prom_port());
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

    SetupRoutes();

    if (config_.raft_endpoint() == "none" || config_.raft_endpoint().empty()) {
        LOG(INFO) << "RAFT disabled for WatzmannServer";
    } else {
        LOG(INFO) << "Initializing RAFT for WatzmannServer";
        // RAFT initialization
        sm_ = nuraft::cs_new<WatzmannStateMachine>(nullptr, registry_.get());
        smgr_ = nuraft::cs_new<WatzmannStateManager>(config_.server_id(), config_.raft_endpoint());

        nuraft::raft_params params;
        params.heart_beat_interval_ = 500;
        params.election_timeout_lower_bound_ = 1000;
        params.election_timeout_upper_bound_ = 2000;

        nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>();
        nuraft::asio_service::options asio_opts;
        asio_opts.thread_pool_size_ = 1; // Single thread for RAFT to reduce contention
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
        // Wait a bit to ensure shared_ptr is fully ready and background threads can see it
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        LOG(INFO) << "RAFT server created for WatzmannServer";

        // Set callback function after server creation but before it might trigger too many events
        ctx_->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
            if (!sm_) return nuraft::cb_func::Ok;
            if (type == nuraft::cb_func::BecomeLeader) {
                sm_->on_role_change(nuraft::srv_role::leader);
            } else if (type == nuraft::cb_func::BecomeFollower) {
                sm_->on_role_change(nuraft::srv_role::follower);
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

        // Add RAFT participants to SystemInfo
        auto raft_config = smgr_->load_config();
        for (const auto& srv : raft_config->get_servers()) {
            std::string raft_addr = srv->get_endpoint();
            std::string web_url = "";
            // If it's our own endpoint, we know our web port
            if (raft_addr == config_.raft_endpoint()) {
                web_url = absl::StrFormat("http://localhost:%d/status", config_.web_port());
            }
            SystemInfo::Get().AddRaftParticipant(raft_addr, web_url);
        }
    }

    int num_shards = 5; // Default or from global config (passed via prefix_len hack for now or just hardcoded)
    service_ = std::make_unique<WatzmannServiceImpl>(config_.prefix_len(), num_shards, std::make_shared<RaftServerWrapper>(raft_instance_));
    
    if (sm_) {
        sm_->set_service(service_.get());
        sm_->on_role_change(nuraft::srv_role::follower);
    }
}

WatzmannServer::~WatzmannServer() {
    Stop();
}

void WatzmannServer::Run() {
    running_ = true;
    
    // Metric update thread
    std::thread metric_thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    });
    metric_thread.detach();

    // Start HTTP server
    http_thread_ = std::thread([this]() {
        LOG(INFO) << "Watzmann (HTTP) listening on port " << config_.web_port();
        try {
            if (!http_svr_.listen("0.0.0.0", config_.web_port())) {
                LOG(ERROR) << "Failed to start HTTP server on port " << config_.web_port();
            }
        } catch (...) {
            LOG(ERROR) << "Exception in HTTP server listen";
        }
    });

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", config_.rpc_port());
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());

    grpc_server_ = builder.BuildAndStart();
    LOG(INFO) << "Watzmann (gRPC) listening on " << server_address;

    grpc_server_->Wait();
}

void WatzmannServer::Stop() {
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

void WatzmannServer::SetupRoutes() {
    http_svr_.Get("/status", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetStatusHtml("Watzmann Status", config_), "text/html");
    });
    http_svr_.Get("/rpc", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetRpcHtml("Watzmann RPCs", Metrics::Get().GetRpcStats(), Metrics::Get().GetLastRequests()), "text/html");
    });
    http_svr_.Get("/logs", [this](const httplib::Request& req, httplib::Response& res) {
        HandleLogs(req, res);
    });
    http_svr_.Get("/cluster", [this](const httplib::Request& req, httplib::Response& res) {
        auto watzlets = service_->GetWatzlets();
        auto watzups = service_->GetWatzups();
        auto now = std::chrono::system_clock::now();

        bool json_requested = false;
        if (req.has_header("Accept")) {
            if (req.get_header_value("Accept").find("application/json") != std::string::npos) {
                json_requested = true;
            }
        }

        if (json_requested) {
            std::string json = "{\"watzlets\":[";
            bool first = true;
            for (const auto& [id, info] : watzlets) {
                if (!first) json += ",";
                first = false;
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                json += absl::StrFormat(R"({"shard_id":%d, "address":"%s", "is_leader":%s, "num_keys":%lld, "data_size":%lld, "last_seen_seconds_ago":%lld})",
                    info.id, info.address, info.is_leader ? "true" : "false", (long long)info.num_keys, (long long)info.data_size, (long long)diff);
            }
            json += "], \"watzups\":[";
            first = true;
            for (const auto& [id, info] : watzups) {
                if (!first) json += ",";
                first = false;
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                json += absl::StrFormat(R"({"id":%d, "address":"%s", "last_seen_seconds_ago":%lld})",
                    info.id, info.address, (long long)diff);
            }
            json += "]}";
            res.set_content(json, "application/json");
        } else {
            std::string cluster_html = "<html><head><link rel='stylesheet' href='https://cdn.jsdelivr.net/npm/bulma@1.0.2/css/bulma.min.css'></head><body>";
            cluster_html += StatusPage::GetNavbar("Cluster");
            cluster_html += "<section class='section'><div class='container'><h1 class='title'>WatzDB Cluster Status</h1>";
            
            cluster_html += "<h2 class='subtitle'>Watzlets</h2>";
            cluster_html += "<table class='table is-fullwidth is-striped'><thead><tr><th>Shard ID</th><th>Address</th><th>Role</th><th>Keys</th><th>Size (B)</th><th>Last Seen</th><th>Status</th><th>Link</th></tr></thead><tbody>";
            
            for (const auto& [id, info] : watzlets) {
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                std::string status;
                if (diff < 15) {
                    status = "<span class='tag is-success'>Healthy</span>";
                } else if (diff < 30) {
                    status = "<span class='tag is-warning'>Lagging</span>";
                } else {
                    status = "<span class='tag is-danger'>Missing</span>";
                }
                
                // Address is registered as hostname:rpc_port
                // We want to link to web_port.
                std::string web_addr = info.address;
                size_t colon = web_addr.find(':');
                if (colon != std::string::npos) {
                    web_addr = web_addr.substr(0, colon + 1) + std::to_string(info.web_port);
                }
                
                cluster_html += absl::StrFormat("<tr><td>%d</td><td>%s</td><td>%s</td><td>%lld</td><td>%lld</td><td>%lld seconds ago</td><td>%s</td><td><a href='http://%s/status'>Status</a></td></tr>",
                    info.id, info.address, info.is_leader ? "<b>Leader</b>" : "Follower", (long long)info.num_keys, (long long)info.data_size, (long long)diff, status, web_addr);
            }
            cluster_html += "</tbody></table>";

            cluster_html += "<h2 class='subtitle mt-5'>Watzups</h2>";
            cluster_html += "<table class='table is-fullwidth is-striped'><thead><tr><th>ID</th><th>Address</th><th>Last Seen</th><th>Status</th><th>Link</th></tr></thead><tbody>";
            for (const auto& [id, info] : watzups) {
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                std::string status;
                if (diff < 15) {
                    status = "<span class='tag is-success'>Healthy</span>";
                } else if (diff < 30) {
                    status = "<span class='tag is-warning'>Lagging</span>";
                } else {
                    status = "<span class='tag is-danger'>Missing</span>";
                }
                
                std::string web_addr = info.address;
                size_t colon = web_addr.find(':');
                if (colon != std::string::npos) {
                    web_addr = web_addr.substr(0, colon + 1) + std::to_string(info.web_port);
                }

                cluster_html += absl::StrFormat("<tr><td>%d</td><td>%s</td><td>%lld seconds ago</td><td>%s</td><td><a href='http://%s/status'>Status</a></td></tr>",
                    info.id, info.address, (long long)diff, status, web_addr);
            }
            cluster_html += "</tbody></table>";
            
            cluster_html += "</div></section></body></html>";
            res.set_content(cluster_html, "text/html");
        }
    });

    http_svr_.Get("/", [](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });
}

void WatzmannServer::HandleLogs(const httplib::Request&, httplib::Response& res) {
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
    res.set_content(StatusPage::GetLogsHtml("Watzmann Logs", content), "text/html");
}

void WatzmannServer::StartHttpServer() {
    SetupRoutes();
    http_thread_ = std::thread([this]() {
        int port = config_.web_port();
        LOG(INFO) << "Watzmann (HTTP) listening on port " << port;
        if (!http_svr_.listen("0.0.0.0", port)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << port;
        }
    });
}

} // namespace watzdb
