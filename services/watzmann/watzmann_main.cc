#include <iostream>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>
#include "watzmann_service.h"
#include "watzmann.grpc.pb.h"
#include "absl/strings/str_format.h"
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"
#include <cpprest/http_listener.h>
#include <cpprest/json.h>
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

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");

void handle_get(web::http::http_request request, watzdb::WatzmannServiceImpl* service, prometheus::Registry* registry) {
    auto watzlets = service->GetWatzlets();
    auto now = std::chrono::system_clock::now();
    
    // Check path
    auto path = request.relative_uri().path();
    if (path == U("/metrics")) {
        prometheus::TextSerializer serializer;
        std::string metrics = serializer.Serialize(registry->Collect());
        request.reply(web::http::status_codes::OK, metrics, "text/plain; version=0.0.4");
        return;
    }

    // Check if JSON is requested via Accept header
    bool json_requested = false;
    auto headers = request.headers();
    if (headers.has(web::http::header_names::accept)) {
        if (headers[web::http::header_names::accept].find(U("application/json")) != std::string::npos) {
            json_requested = true;
        }
    }

    if (json_requested) {
        web::json::value result = web::json::value::array();
        int i = 0;
        for (const auto& [id, info] : watzlets) {
            web::json::value obj = web::json::value::object();
            obj[U("shard_id")] = web::json::value::number(info.id);
            obj[U("address")] = web::json::value::string(utility::conversions::to_string_t(info.address));
            obj[U("is_leader")] = web::json::value::boolean(info.is_leader);
            obj[U("num_keys")] = web::json::value::number(info.num_keys);
            obj[U("data_size")] = web::json::value::number(info.data_size);
            auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
            obj[U("last_seen_seconds_ago")] = web::json::value::number((int32_t)diff);
            result[i++] = obj;
        }
        request.reply(web::http::status_codes::OK, result);
        return;
    }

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
    
    request.reply(web::http::status_codes::OK, html, "text/html");
}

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

    watzdb::WatzmannServiceImpl service(prefix_len, num_shards, registry.get());

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_port));
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(static_cast<watzdb::WatzletRegistry::Service*>(&service));
    builder.RegisterService(static_cast<watzdb::Watzup::Service*>(&service));

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG(INFO) << "Watzmann (gRPC) listening on " << server_address;

    // HTTP Server
    std::string http_addr = absl::StrFormat("http://0.0.0.0:%d", absl::GetFlag(FLAGS_http_port));
    web::http::experimental::listener::http_listener listener(http_addr);
    listener.support(web::http::methods::GET, [&service, registry](web::http::http_request req) {
        handle_get(req, &service, registry.get());
    });

    try {
        listener.open().wait();
        LOG(INFO) << "Watzmann (HTTP) listening on " << http_addr;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start HTTP server: " << e.what();
    }

    server->Wait();

    return 0;
}
