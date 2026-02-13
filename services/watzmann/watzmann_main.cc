#include <iostream>
#include <fstream>
#include <google/protobuf/text_format.h>
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"
#include "watzmann_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50061, "gRPC port to listen on");
ABSL_FLAG(int32_t, web_port, 8080, "HTTP port to listen on");
ABSL_FLAG(int32_t, prom_port, 9092, "Prometheus port");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6002", "RAFT endpoint");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);
    if (!config_path.empty()) {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(ERROR) << "Failed to parse config from " << config_path;
        }
    }

    auto* watzmann_config = global_config.mutable_watzmann();
    
    // Override with flags if provided or if not in config
    if (absl::GetFlag(FLAGS_rpc_port) != 50061 || watzmann_config->rpc_port() == 0) {
        watzmann_config->set_rpc_port(absl::GetFlag(FLAGS_rpc_port));
    }
    if (absl::GetFlag(FLAGS_web_port) != 8080 || watzmann_config->web_port() == 0) {
        watzmann_config->set_web_port(absl::GetFlag(FLAGS_web_port));
    }
    if (absl::GetFlag(FLAGS_prom_port) != 9092 || watzmann_config->prom_port() == 0) {
        watzmann_config->set_prom_port(absl::GetFlag(FLAGS_prom_port));
    }
    if (absl::GetFlag(FLAGS_prefix_len) != 3 || watzmann_config->prefix_len() == 0) {
        watzmann_config->set_prefix_len(absl::GetFlag(FLAGS_prefix_len));
    }
    if (absl::GetFlag(FLAGS_server_id) != 1 || watzmann_config->server_id() == 0) {
        watzmann_config->set_server_id(absl::GetFlag(FLAGS_server_id));
    }
    if (absl::GetFlag(FLAGS_raft_endpoint) != "localhost:6002" || watzmann_config->raft_endpoint().empty()) {
        watzmann_config->set_raft_endpoint(absl::GetFlag(FLAGS_raft_endpoint));
    }

    watzdb::WatzmannServer server(*watzmann_config);
    server.Run();

    return 0;
}
