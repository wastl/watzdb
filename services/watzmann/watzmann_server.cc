#include "watzmann_server.h"
#include <fstream>
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <chrono>

namespace watzdb {

WatzmannServer::WatzmannServer(const WatzmannConfig& config) : config_(config) {
    // Prometheus setup
    exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
    registry_ = std::make_shared<prometheus::Registry>();
    exposer_->RegisterCollectable(registry_);

    // RAFT initialization
    sm_ = nuraft::cs_new<WatzmannStateMachine>(nullptr, registry_.get());
    smgr_ = nuraft::cs_new<WatzmannStateManager>(config_.server_id(), config_.raft_endpoint());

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

    int num_shards = 5; // Default or from global config (passed via prefix_len hack for now or just hardcoded)
    service_ = std::make_unique<WatzmannServiceImpl>(config_.prefix_len(), num_shards, raft_instance_, registry_.get());
    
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
    
    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", config_.rpc_port());
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());

    grpc_server_ = builder.BuildAndStart();
    LOG(INFO) << "Watzmann (gRPC) listening on " << server_address;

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
    http_svr_.Get("/", [this](const httplib::Request& req, httplib::Response& res) {
        auto watzlets = service_->GetWatzlets();
        auto now = std::chrono::system_clock::now();

        bool json_requested = false;
        if (req.has_header("Accept")) {
            if (req.get_header_value("Accept").find("application/json") != std::string::npos) {
                json_requested = true;
            }
        }

        if (json_requested) {
            std::string json = "[";
            bool first = true;
            for (const auto& [id, info] : watzlets) {
                if (!first) json += ",";
                first = false;
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                json += absl::StrFormat(R"({"shard_id":%d, "address":"%s", "is_leader":%s, "num_keys":%ld, "data_size":%ld, "last_seen_seconds_ago":%d})",
                    info.id, info.address, info.is_leader ? "true" : "false", info.num_keys, info.data_size, (int32_t)diff);
            }
            json += "]";
            res.set_content(json, "application/json");
        } else {
            std::string html = "<html><head><link rel='stylesheet' href='https://cdn.jsdelivr.net/npm/bulma@0.9.4/css/bulma.min.css'></head><body>";
            html += "<section class='section'><div class='container'><h1 class='title'>WatzDB Cluster Status</h1>";
            html += "<table class='table is-fullwidth is-striped'><thead><tr><th>Shard ID</th><th>Address</th><th>Role</th><th>Keys</th><th>Size (B)</th><th>Last Seen</th><th>Status</th></tr></thead><tbody>";
            
            for (const auto& [id, info] : watzlets) {
                auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
                std::string status = (diff < 30) ? "<span class='tag is-success'>Healthy</span>" : "<span class='tag is-danger'>Down</span>";
                
                html += absl::StrFormat("<tr><td>%d</td><td>%s</td><td>%s</td><td>%ld</td><td>%ld</td><td>%d seconds ago</td><td>%s</td></tr>",
                    info.id, info.address, info.is_leader ? "<b>Leader</b>" : "Follower", info.num_keys, info.data_size, diff, status);
            }
            
            html += "</tbody></table></div></section></body></html>";
            res.set_content(html, "text/html");
        }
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
