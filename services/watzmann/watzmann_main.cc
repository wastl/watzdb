#include <iostream>
#include <memory>
#include <string>
#include <vector>
#include <chrono>
#include <thread>

#include <grpcpp/grpcpp.h>
#include "watzmann_service.h"
#include "watzmann_raft.h"
#include "watzmann.grpc.pb.h"
#include "absl/strings/str_format.h"
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"


#include "httplib.h"

#include <prometheus/exposer.h>
#include <prometheus/registry.h>
#include <prometheus/text_serializer.h>
#include <fstream>
#include <google/protobuf/text_format.h>
#include "config.pb.h"

ABSL_FLAG(int32_t, port, 50061, "gRPC port to listen on");
ABSL_FLAG(int32_t, prom_port, 9092, "Prometheus port");
ABSL_FLAG(int32_t, http_port, 8080, "HTTP port to listen on");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6002", "RAFT endpoint");
ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    watzdb::GlobalConfig global_config;
    int32_t prefix_len = absl::GetFlag(FLAGS_prefix_len);
    int32_t num_shards = 5; // Default

    std::string config_path = absl::GetFlag(FLAGS_config);
    if (!config_path.empty()) {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(ERROR) << "Failed to parse config from " << config_path;
        } else {
            prefix_len = global_config.prefix_len();
            if (global_config.clusters_size() > 0) {
                num_shards = global_config.clusters(0).num_shards();
            }
        }
    }

    // Prometheus setup
    prometheus::Exposer exposer{absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_prom_port))};
    auto registry = std::make_shared<prometheus::Registry>();
    exposer.RegisterCollectable(registry);

    // RAFT initialization for Watzmann
    nuraft::ptr<watzdb::WatzmannStateMachine> sm = nuraft::cs_new<watzdb::WatzmannStateMachine>(nullptr, registry.get());
    nuraft::ptr<watzdb::WatzmannStateManager> smgr = nuraft::cs_new<watzdb::WatzmannStateManager>(absl::GetFlag(FLAGS_server_id), absl::GetFlag(FLAGS_raft_endpoint));
    
    nuraft::raft_params params;
    params.heart_beat_interval_ = 200;
    params.election_timeout_lower_bound_ = 400;
    params.election_timeout_upper_bound_ = 800;

    nuraft::ptr<nuraft::logger> null_logger;
    nuraft::asio_service::options asio_opts;
    nuraft::ptr<nuraft::asio_service> asio_svc = nuraft::cs_new<nuraft::asio_service>(asio_opts, null_logger);

    nuraft::ptr<nuraft::context> ctx = nuraft::cs_new<nuraft::context>(
        (nuraft::ptr<nuraft::state_mgr>&)smgr,
        (nuraft::ptr<nuraft::state_machine>&)sm,
        (nuraft::ptr<nuraft::rpc_listener>&)asio_svc,
        (nuraft::ptr<nuraft::logger>&)null_logger,
        (nuraft::ptr<nuraft::rpc_client_factory>&)asio_svc,
        (nuraft::ptr<nuraft::delayed_task_scheduler>&)asio_svc,
        params);

    nuraft::ptr<nuraft::raft_server> raft_instance = nuraft::cs_new<nuraft::raft_server>(ctx.get());

    watzdb::WatzmannServiceImpl service(prefix_len, num_shards, raft_instance, registry.get());
    
    sm->set_service(&service);
    sm->on_role_change(nuraft::srv_role::follower); // Initial role
    
    // In many NuRaft versions, bootstrap() is used to initialize the first node.
    // If not available, we assume the config provided by StateManager is used.
    // raft_instance->bootstrap(); 
    
    ctx->set_cb_func([sm](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            sm->on_role_change(nuraft::srv_role::leader);
        } else if (type == nuraft::cb_func::BecomeFollower) {
            sm->on_role_change(nuraft::srv_role::follower);
        }
        return nuraft::cb_func::Ok;
    });

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_port));
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG(INFO) << "Watzmann (gRPC) listening on " << server_address;

    // HTTP Server using cpp-httplib
    httplib::Server svr;

    svr.Get("/", [&](const httplib::Request& req, httplib::Response& res) {
        auto watzlets = service.GetWatzlets();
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

    std::thread http_thread([&]() {
        int port = absl::GetFlag(FLAGS_http_port);
        LOG(INFO) << "Watzmann (HTTP) listening on port " << port;
        if (!svr.listen("0.0.0.0", port)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << port;
        }
    });

    server->Wait();
    svr.stop();
    if (http_thread.joinable()) http_thread.join();

    return 0;
}
