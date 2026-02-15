#include <iostream>
#include <fstream>
#include <csignal>
#include <google/protobuf/text_format.h>
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/log/globals.h"
#include "absl/log/log.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/log/log_entry.h"
#include "absl/strings/str_format.h"
#include "absl/debugging/failure_signal_handler.h"
#include "absl/debugging/symbolize.h"
#include "services/common/system_info.h"
#include "watzmann_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50061, "gRPC port to listen on");
ABSL_FLAG(int32_t, web_port, 8080, "HTTP port to listen on");
ABSL_FLAG(int32_t, prom_port, 9092, "Prometheus port");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6002", "RAFT endpoint");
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
        std::string log_file = absl::StrFormat("%s/watzmann.log", absl::GetFlag(FLAGS_log_dir));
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
    if (!absl::GetFlag(FLAGS_public_addr).empty()) {
        watzmann_config->set_public_addr(absl::GetFlag(FLAGS_public_addr));
    }

    watzdb::WatzmannServer server(*watzmann_config);
    
    watzdb::SystemInfo::Get().SetShutdownCallback([&server]() {
        LOG(INFO) << "Shutdown signal received, stopping Watzmann...";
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
