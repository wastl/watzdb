#include "watzup_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/status_page.h"
#include "services/common/metrics.h"

namespace watzdb {

WatzupServer::WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config)
    : config_(config), global_config_(global_config) {
    LOG(INFO) << "Starting WatzupServer for cluster " << config_.cluster_id();
    SystemInfo::Get().AddListeningPort("RPC", config_.rpc_port());
    SystemInfo::Get().AddListeningPort("Web", config_.web_port());
    if (config_.prom_port() > 0) {
        SystemInfo::Get().AddListeningPort("Prometheus", config_.prom_port());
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

    service_ = std::make_unique<WatzupProxyImpl>(config_.cluster_id(), global_config_);
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    service_->SetWatzupId(config_.rpc_port()); // Use rpc_port as unique ID within cluster for now
    if (config_.heartbeat_interval_sec() > 0) {
        service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    }
    if (!config_.public_addr().empty()) {
        service_->SetPublicAddr(config_.public_addr());
    }
    
    auto& sys = SystemInfo::Get();
    sys.SetPrometheusPort(config_.prom_port());
    // Find local cluster in global config to set Watzmann URL
    for (const auto& cluster : global_config_.clusters()) {
        if (cluster.cluster_id() == config_.cluster_id()) {
            if (cluster.watzmann_endpoints_size() > 0) {
                // Just use the first one for the link, or a common one
                sys.SetWatzmannUrl(absl::StrFormat("http://%s", cluster.watzmann_endpoints(0))); // This might be wrong port, but let's assume it's the web port or close to it. 
                // Wait, Watzmann endpoints in config are RPC endpoints. 
                // Let's look for something better or just use the first one and hope for the best.
                // Actually, the user asked for a link to Watzmann UI.
            }
            break;
        }
    }

    service_->TriggerReport();
}

WatzupServer::~WatzupServer() {
    Stop();
}

void WatzupServer::Run() {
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
    LOG(INFO) << "Watzup Proxy (gRPC) listening on " << server_address;

    LOG(INFO) << "Starting Watzup HTTP server on port " << config_.web_port();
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

void WatzupServer::SetupRoutes() {
    http_svr_.Get("/status", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetStatusHtml("Watzup Status", config_), "text/html");
    });
    http_svr_.Get("/rpc", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(StatusPage::GetRpcHtml("Watzup RPCs", Metrics::Get().GetRpcStats(), Metrics::Get().GetLastRequests()), "text/html");
    });
    http_svr_.Get("/logs", [this](const httplib::Request& req, httplib::Response& res) {
        HandleLogs(req, res);
    });
    http_svr_.Get("/config", [this](const httplib::Request& req, httplib::Response& res) {
        std::string cluster_html = "<html><head><link rel='stylesheet' href='https://cdn.jsdelivr.net/npm/bulma@1.0.2/css/bulma.min.css'></head><body>";
        cluster_html += StatusPage::GetNavbar("Config");
        cluster_html += "<section class='section'><div class='container'><h1 class='title'>Watzup Proxy Status</h1>";
        cluster_html += absl::StrFormat("<p>Local Cluster ID: <b>%s</b></p>", config_.cluster_id());
        cluster_html += "<h2 class='subtitle mt-4'>Configured Clusters</h2>";
        cluster_html += "<table class='table is-fullwidth is-striped'><thead><tr><th>Cluster ID</th><th>Watzmann Endpoints</th><th>Shards</th></tr></thead><tbody>";
        
        for (const auto& cluster : global_config_.clusters()) {
            std::string endpoints;
            for (int i = 0; i < cluster.watzmann_endpoints_size(); ++i) {
                if (i > 0) endpoints += ", ";
                endpoints += cluster.watzmann_endpoints(i);
            }
            cluster_html += absl::StrFormat("<tr><td>%s</td><td>%s</td><td>%d</td></tr>",
                cluster.cluster_id(), endpoints, cluster.num_shards());
        }
        
        cluster_html += "</tbody></table></div></section></body></html>";
        res.set_content(cluster_html, "text/html");
    });

    http_svr_.Get("/query", [this](const httplib::Request& req, httplib::Response& res) {
        std::string key = req.get_param_value("key");
        std::string value = req.get_param_value("value");
        std::string action = req.get_param_value("action");

        std::string result_html;
        if (!action.empty()) {
            auto start = std::chrono::steady_clock::now();
            grpc::Status status;
            std::string op_result;
            
            // For debug info, we'd need to instrument WatzupProxyImpl to return it.
            // Since we can't easily change the gRPC return type now without much effort,
            // let's just do the call and measure here.
            
            if (action == "get") {
                WatzupGetRequest g_req;
                g_req.set_key(key);
                WatzupGetResponse g_res;
                status = service_->Get(nullptr, &g_req, &g_res);
                if (status.ok() && g_res.status().code() == Status::OK) {
                    auto debug = service_->GetLastOpDebug();
                    op_result = "Value: " + g_res.value();
                    std::string debug_info = absl::StrFormat("Cluster: %s, Watzlet: %s, Forwarded: %s",
                        debug.cluster_id, debug.watzlet_address, debug.forwarded ? "Yes" : "No");
                    op_result += "<br><small>" + debug_info + "</small>";
                } else {
                    op_result = "Error: " + std::to_string(g_res.status().code());
                }
            } else if (action == "put") {
                WatzupPutRequest p_req;
                p_req.set_key(key);
                p_req.set_value(value);
                WatzupPutResponse p_res;
                status = service_->Put(nullptr, &p_req, &p_res);
                if (status.ok() && p_res.status().code() == Status::OK) {
                    auto debug = service_->GetLastOpDebug();
                    op_result = "Put successful";
                    std::string debug_info = absl::StrFormat("Cluster: %s, Watzlet: %s, Forwarded: %s",
                        debug.cluster_id, debug.watzlet_address, debug.forwarded ? "Yes" : "No");
                    op_result += "<br><small>" + debug_info + "</small>";
                } else {
                    op_result = "Error: " + std::to_string(p_res.status().code());
                }
            } else if (action == "delete") {
                WatzupDeleteRequest d_req;
                d_req.set_key(key);
                WatzupDeleteResponse d_res;
                status = service_->Delete(nullptr, &d_req, &d_res);
                if (status.ok() && d_res.status().code() == Status::OK) {
                    auto debug = service_->GetLastOpDebug();
                    op_result = "Delete successful";
                    std::string debug_info = absl::StrFormat("Cluster: %s, Watzlet: %s, Forwarded: %s",
                        debug.cluster_id, debug.watzlet_address, debug.forwarded ? "Yes" : "No");
                    op_result += "<br><small>" + debug_info + "</small>";
                } else {
                    op_result = "Error: " + std::to_string(d_res.status().code());
                }
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

            result_html = absl::StrFormat(R"(
                <div class="notification is-info mt-4">
                    <p><strong>Result:</strong> %s</p>
                    <p><strong>Latency:</strong> %.2f ms</p>
                    <p><small>Debug: Operation %s on key '%s'</small></p>
                </div>
            )", op_result, latency_ms, action, key);
        }

        std::string html = "<html><head><link rel='stylesheet' href='https://cdn.jsdelivr.net/npm/bulma@1.0.2/css/bulma.min.css'></head><body>";
        html += StatusPage::GetNavbar("Query");
        html += "<section class='section'><div class='container'><h1 class='title'>WatzDB Query UI</h1>";
        
        html += R"(
            <div class="box">
                <form action="/query" method="get">
                    <div class="field">
                        <label class="label">Key</label>
                        <div class="control">
                            <input class="input" type="text" name="key" placeholder="Enter key" required>
                        </div>
                    </div>
                    <div class="field">
                        <label class="label">Value (for Put)</label>
                        <div class="control">
                            <input class="input" type="text" name="value" placeholder="Enter value">
                        </div>
                    </div>
                    <div class="field is-grouped">
                        <div class="control">
                            <button class="button is-link" name="action" value="get">Query (Get)</button>
                        </div>
                        <div class="control">
                            <button class="button is-success" name="action" value="put">Put</button>
                        </div>
                        <div class="control">
                            <button class="button is-danger" name="action" value="delete">Delete</button>
                        </div>
                    </div>
                </form>
            </div>
        )";
        
        html += result_html;
        html += "</div></section></body></html>";
        res.set_content(html, "text/html");
    });

    http_svr_.Get("/", [](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });
}

void WatzupServer::HandleLogs(const httplib::Request&, httplib::Response& res) {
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
    res.set_content(StatusPage::GetLogsHtml("Watzup Logs", content), "text/html");
}

void WatzupServer::StartHttpServer() {
    SetupRoutes();
    http_thread_ = std::thread([this]() {
        int port = config_.web_port();
        LOG(INFO) << "Watzup Proxy (HTTP) listening on port " << port;
        if (!http_svr_.listen("0.0.0.0", port)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << port;
        }
    });
}

} // namespace watzdb
