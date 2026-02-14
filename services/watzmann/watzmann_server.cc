#include "watzmann_server.h"
#include <fstream>
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <chrono>
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"

namespace watzdb {

WatzmannServer::WatzmannServer(const WatzmannConfig& config) : config_(config) {
    LOG(INFO) << "Starting WatzmannServer with server_id=" << config_.server_id() << " raft_endpoint=" << config_.raft_endpoint();
    SystemInfo::Get().AddListeningPort("RPC", config_.rpc_port());
    SystemInfo::Get().AddListeningPort("Web", config_.web_port());
    SystemInfo::Get().AddListeningPort("Prometheus", config_.prom_port());
    SystemInfo::Get().SetPrometheusPort(config_.prom_port());
    size_t colon = config_.raft_endpoint().find(':');
    if (colon != std::string::npos) {
        SystemInfo::Get().AddListeningPort("RAFT", std::stoi(config_.raft_endpoint().substr(colon + 1)));
    }

    // Prometheus setup
    exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
    registry_ = std::make_shared<prometheus::Registry>();
    exposer_->RegisterCollectable(registry_);

    Metrics::Get().Initialize(registry_);

    LOG(INFO) << "Initializing RAFT for WatzmannServer";
    // RAFT initialization
    sm_ = nuraft::cs_new<WatzmannStateMachine>(nullptr, registry_.get());
    smgr_ = nuraft::cs_new<WatzmannStateManager>(config_.server_id(), config_.raft_endpoint());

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
    LOG(INFO) << "RAFT server created for WatzmannServer";

    // Add RAFT participants to SystemInfo
    auto raft_config = smgr_->load_config();
    for (const auto& srv : raft_config->get_servers()) {
        SystemInfo::Get().AddRaftParticipant(srv->get_endpoint());
    }

    int num_shards = 5; // Default or from global config (passed via prefix_len hack for now or just hardcoded)
    service_ = std::make_unique<WatzmannServiceImpl>(config_.prefix_len(), num_shards, raft_instance_);
    
    sm_->set_service(service_.get());
    sm_->on_role_change(nuraft::srv_role::follower);

    ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            sm_->on_role_change(nuraft::srv_role::leader);
        } else if (type == nuraft::cb_func::BecomeFollower) {
            sm_->on_role_change(nuraft::srv_role::follower);
        }
        return nuraft::cb_func::Ok;
    });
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

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", config_.rpc_port());
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());

    grpc_server_ = builder.BuildAndStart();
    LOG(INFO) << "Watzmann (gRPC) listening on " << server_address;

    LOG(INFO) << "Starting Watzmann HTTP server on port " << config_.web_port();
    StartHttpServer();

    grpc_server_->Wait();
}

void WatzmannServer::Stop() {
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

void WatzmannServer::StartHttpServer() {
    http_svr_.Get("/status", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetStatusHtml("Watzmann Status", config_), "text/html");
    });
    http_svr_.Get("/rpc", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetRpcHtml("Watzmann RPCs", Metrics::Get().GetRpcStats(), Metrics::Get().GetLastRequests()), "text/html");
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
                json += absl::StrFormat(R"({"shard_id":%d, "address":"%s", "is_leader":%s, "num_keys":%ld, "data_size":%ld, "last_seen_seconds_ago":%d})",
                    info.id, info.address, info.is_leader ? "true" : "false", info.num_keys, info.data_size, (int32_t)diff);
            }
            json += "], \"watzups\":[";
            first = true;
            for (const auto& [id, info] : watzups) {
                if (!first) json += ",";
                first = false;
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                json += absl::StrFormat(R"({"id":"%s", "address":"%s", "last_seen_seconds_ago":%d})",
                    info.id, info.address, (int32_t)diff);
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
                
                cluster_html += absl::StrFormat("<tr><td>%d</td><td>%s</td><td>%s</td><td>%ld</td><td>%ld</td><td>%d seconds ago</td><td>%s</td><td><a href='http://%s/status'>Status</a></td></tr>",
                    info.id, info.address, info.is_leader ? "<b>Leader</b>" : "Follower", info.num_keys, info.data_size, diff, status, web_addr);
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

                cluster_html += absl::StrFormat("<tr><td>%s</td><td>%s</td><td>%d seconds ago</td><td>%s</td><td><a href='http://%s/status'>Status</a></td></tr>",
                    info.id, info.address, diff, status, web_addr);
            }
            cluster_html += "</tbody></table>";
            
            cluster_html += "</div></section></body></html>";
            res.set_content(cluster_html, "text/html");
        }
    });

    http_svr_.Get("/", [](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });

    http_thread_ = std::thread([this]() {
        int port = config_.web_port();
        LOG(INFO) << "Watzmann (HTTP) listening on port " << port;
        if (!http_svr_.listen("0.0.0.0", port)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << port;
        }
    });
}

} // namespace watzdb
