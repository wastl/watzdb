#include <iostream>
#include <fstream>
#include <google/protobuf/text_format.h>
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"
#include "watzup_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50071, "Port to listen on");
ABSL_FLAG(int32_t, web_port, 8081, "HTTP port to listen on");
ABSL_FLAG(int32_t, prom_port, 9093, "Prometheus port");
ABSL_FLAG(std::string, cluster_id, "1", "Local cluster ID");
ABSL_FLAG(int32_t, heartbeat_interval, 5, "Heartbeat interval in seconds");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);
    if (config_path.empty()) {
        LOG(WARNING) << "Config path is empty, using defaults and flags";
    } else {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(ERROR) << "Failed to parse config from " << config_path;
        }
    }

    auto* watzup_config = global_config.mutable_watzup();
    
    if (absl::GetFlag(FLAGS_rpc_port) != 50071 || watzup_config->rpc_port() == 0) {
        watzup_config->set_rpc_port(absl::GetFlag(FLAGS_rpc_port));
    }
    if (absl::GetFlag(FLAGS_web_port) != 8081 || watzup_config->web_port() == 0) {
        watzup_config->set_web_port(absl::GetFlag(FLAGS_web_port));
    }
    if (absl::GetFlag(FLAGS_prom_port) != 9093 || watzup_config->prom_port() == 0) {
        watzup_config->set_prom_port(absl::GetFlag(FLAGS_prom_port));
    }
    if (absl::GetFlag(FLAGS_cluster_id) != "1" || watzup_config->cluster_id().empty()) {
        watzup_config->set_cluster_id(absl::GetFlag(FLAGS_cluster_id));
    }
    if (absl::GetFlag(FLAGS_heartbeat_interval) != 5 || watzup_config->heartbeat_interval_sec() == 0) {
        watzup_config->set_heartbeat_interval_sec(absl::GetFlag(FLAGS_heartbeat_interval));
    }

    watzdb::WatzupServer server(*watzup_config, global_config);
    server.Run();

    return 0;
}
