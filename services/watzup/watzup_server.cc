#include "watzup_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"

namespace watzdb {

WatzupServer::WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config)
    : config_(config), global_config_(global_config) {
    service_ = std::make_unique<WatzupProxyImpl>(config_.cluster_id(), global_config_);
}

WatzupServer::~WatzupServer() {
    Stop();
}

void WatzupServer::Run() {
    running_ = true;
    
    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", config_.rpc_port());
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());

    grpc_server_ = builder.BuildAndStart();
    LOG(INFO) << "Watzup Proxy (gRPC) listening on " << server_address;

    StartHttpServer();

    grpc_server_->Wait();
}

void WatzupServer::Stop() {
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

void WatzupServer::StartHttpServer() {
    http_svr_.Get("/", [this](const httplib::Request& req, httplib::Response& res) {
        std::string html = "<html><head><link rel='stylesheet' href='https://cdn.jsdelivr.net/npm/bulma@0.9.4/css/bulma.min.css'></head><body>";
        html += "<section class='section'><div class='container'><h1 class='title'>Watzup Proxy Status</h1>";
        html += absl::StrFormat("<p>Local Cluster ID: <b>%s</b></p>", config_.cluster_id());
        html += "<h2 class='subtitle mt-4'>Configured Clusters</h2>";
        html += "<table class='table is-fullwidth is-striped'><thead><tr><th>Cluster ID</th><th>Watzmann Endpoints</th><th>Shards</th></tr></thead><tbody>";
        
        for (const auto& cluster : global_config_.clusters()) {
            std::string endpoints;
            for (int i = 0; i < cluster.watzmann_endpoints_size(); ++i) {
                if (i > 0) endpoints += ", ";
                endpoints += cluster.watzmann_endpoints(i);
            }
            html += absl::StrFormat("<tr><td>%s</td><td>%s</td><td>%d</td></tr>",
                cluster.cluster_id(), endpoints, cluster.num_shards());
        }
        
        html += "</tbody></table></div></section></body></html>";
        res.set_content(html, "text/html");
    });

    http_thread_ = std::thread([this]() {
        int port = config_.web_port();
        LOG(INFO) << "Watzup Proxy (HTTP) listening on port " << port;
        if (!http_svr_.listen("0.0.0.0", port)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << port;
        }
    });
}

} // namespace watzdb
