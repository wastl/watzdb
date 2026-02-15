#include <iostream>
#include <fstream>
#include <csignal>
#include <google/protobuf/text_format.h>
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/log/log.h"
#include "absl/log/globals.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/log/log_entry.h"
#include "absl/strings/str_format.h"
#include "absl/debugging/failure_signal_handler.h"
#include "absl/debugging/symbolize.h"
#include "services/common/system_info.h"
#include "watzlet_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50051, "Port to listen on");
ABSL_FLAG(int32_t, web_port, 8082, "HTTP port to listen on");
ABSL_FLAG(int32_t, prom_port, 9091, "Prometheus port");
ABSL_FLAG(std::string, db_path, "/tmp/watzlet_db", "Path to RocksDB");
ABSL_FLAG(int32_t, shard_id, 0, "Shard ID of this watzlet");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6001", "RAFT endpoint");
ABSL_FLAG(std::string, watzmann_addr, "", "Address of Watzmann for reporting");
ABSL_FLAG(int32_t, heartbeat_interval, 5, "Heartbeat interval in seconds");
ABSL_FLAG(std::string, public_addr, "", "Public address (host:port) to report");
ABSL_FLAG(std::string, log_dir, "", "Directory to store log files");

class FileLogSink : public absl::LogSink {
public:
    FileLogSink(const std::string& path) : stream_(path, std::ios::app) {}
    void Send(const absl::LogEntry& entry) override {
        if (stream_.is_open()) {
            stream_ << entry.text_message_with_prefix() << std::endl;
        }
    }
private:
    std::ofstream stream_;
};

int main(int argc, char** argv) {
    absl::InitializeSymbolizer(argv[0]);
    absl::InstallFailureSignalHandler(absl::FailureSignalHandlerOptions());
    absl::ParseCommandLine(argc, argv);
    watzdb::SystemInfo::Get().Initialize(argc, argv);
    
    std::unique_ptr<FileLogSink> sink;
    if (!absl::GetFlag(FLAGS_log_dir).empty()) {
        std::string log_file = absl::StrFormat("%s/watzlet.log", absl::GetFlag(FLAGS_log_dir));
        watzdb::SystemInfo::Get().SetLogFile(log_file);
        sink = std::make_unique<FileLogSink>(log_file);
        absl::AddLogSink(sink.get());
        absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfo);
    }
    absl::InitializeLog();

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);
    if (!config_path.empty()) {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(ERROR) << "Failed to parse config from " << config_path;
        }
    }

    auto* watzlet_config = global_config.mutable_watzlet();
    
    if (absl::GetFlag(FLAGS_rpc_port) != 50051 || watzlet_config->rpc_port() == 0) {
        watzlet_config->set_rpc_port(absl::GetFlag(FLAGS_rpc_port));
    }
    if (absl::GetFlag(FLAGS_web_port) != 8082 || watzlet_config->web_port() == 0) {
        watzlet_config->set_web_port(absl::GetFlag(FLAGS_web_port));
    }
    if (absl::GetFlag(FLAGS_prom_port) != 9091 || watzlet_config->prom_port() == 0) {
        watzlet_config->set_prom_port(absl::GetFlag(FLAGS_prom_port));
    }
    if (absl::GetFlag(FLAGS_db_path) != "/tmp/watzlet_db" || watzlet_config->db_path().empty()) {
        watzlet_config->set_db_path(absl::GetFlag(FLAGS_db_path));
    }
    if (absl::GetFlag(FLAGS_shard_id) != 0 || watzlet_config->shard_id() == 0) {
        watzlet_config->set_shard_id(absl::GetFlag(FLAGS_shard_id));
    }
    if (absl::GetFlag(FLAGS_prefix_len) != 3 || watzlet_config->prefix_len() == 0) {
        watzlet_config->set_prefix_len(absl::GetFlag(FLAGS_prefix_len));
    }
    if (absl::GetFlag(FLAGS_server_id) != 1 || watzlet_config->server_id() == 0) {
        watzlet_config->set_server_id(absl::GetFlag(FLAGS_server_id));
    }
    if (absl::GetFlag(FLAGS_raft_endpoint) != "localhost:6001" || watzlet_config->raft_endpoint().empty()) {
        watzlet_config->set_raft_endpoint(absl::GetFlag(FLAGS_raft_endpoint));
    }
    if (!absl::GetFlag(FLAGS_watzmann_addr).empty() || watzlet_config->watzmann_addr().empty()) {
        watzlet_config->set_watzmann_addr(absl::GetFlag(FLAGS_watzmann_addr));
    }
    if (absl::GetFlag(FLAGS_heartbeat_interval) != 5 || watzlet_config->heartbeat_interval_sec() == 0) {
        watzlet_config->set_heartbeat_interval_sec(absl::GetFlag(FLAGS_heartbeat_interval));
    }
    if (!absl::GetFlag(FLAGS_public_addr).empty()) {
        watzlet_config->set_public_addr(absl::GetFlag(FLAGS_public_addr));
    }
    
    // Extract cluster_id from GlobalConfig if not explicitly set in watzlet_config
    if (watzlet_config->cluster_id().empty()) {
        // Find the cluster that contains our shard_id? Or just take the first one?
        // Usually, in these setups, if we are part of GlobalConfig, we might know which cluster we are.
        // But for now, let's look at the clusters in GlobalConfig.
        if (global_config.clusters_size() > 0) {
            watzlet_config->set_cluster_id(global_config.clusters(0).cluster_id());
        }
    }

    watzdb::WatzletServer server(*watzlet_config);
    
    watzdb::SystemInfo::Get().SetShutdownCallback([&server]() {
        LOG(INFO) << "Shutdown signal received, stopping Watzlet...";
        server.Stop();
    });
    
    std::signal(SIGINT, [](int) { 
        LOG(INFO) << "Caught SIGINT";
        watzdb::SystemInfo::Get().Shutdown(); 
    });
    std::signal(SIGTERM, [](int) { 
        LOG(INFO) << "Caught SIGTERM";
        watzdb::SystemInfo::Get().Shutdown(); 
    });

    server.Run();

    return 0;
}
