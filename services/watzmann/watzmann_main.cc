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
#include "services/common/config/config_utils.h"
#include "watzmann_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50061, "gRPC port to listen on");
ABSL_FLAG(int32_t, web_port, 8080, "HTTP port to listen on");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, cluster_id, 0, "Cluster index to use from GlobalConfig (0-based)");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID (0-based index in cluster; converted to 1-based internally)");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6002", "RAFT endpoint");
ABSL_FLAG(std::string, public_addr, "", "Public address (host:port) to report");
ABSL_FLAG(std::string, log_dir, "", "Directory to store log files");
ABSL_FLAG(std::string, pod_name, "", "Kubernetes pod name to derive server_id from");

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
    
    // Derive server_id from pod_name if provided and server_id is default
    if (!absl::GetFlag(FLAGS_pod_name).empty() && absl::GetFlag(FLAGS_server_id) == 1) {
        std::string pod_name = absl::GetFlag(FLAGS_pod_name);
        size_t last_dash = pod_name.find_last_of('-');
        if (last_dash != std::string::npos) {
            try {
                int32_t id = std::stoi(pod_name.substr(last_dash + 1));
                absl::SetFlag(&FLAGS_server_id, id);
            } catch (...) {
                // ignore
            }
        }
    }

    std::unique_ptr<FileLogSink> sink;
    if (!absl::GetFlag(FLAGS_log_dir).empty()) {
        std::string log_dir = absl::GetFlag(FLAGS_log_dir);
        if (!std::filesystem::exists(log_dir)) {
            std::filesystem::create_directories(log_dir);
        }
        std::string log_file = absl::StrFormat("%s/watzmann.log", log_dir);
        watzdb::SystemInfo::Get().SetLogFile(log_file);
        sink = std::make_unique<FileLogSink>(log_file);
        absl::AddLogSink(sink.get());
        absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfo);
    }
    absl::InitializeLog();

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);

    if (config_path.empty()) {
        LOG(FATAL) << "Config path is empty, Watzmann requires GlobalConfig";
    } else {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(FATAL) << "Failed to parse config from " << config_path;
        }
    }

    int32_t task_id = absl::GetFlag(FLAGS_server_id);
    int32_t cluster_index = absl::GetFlag(FLAGS_cluster_id);

    auto cluster_or = watzdb::ConfigUtils::GetClusterConfig(global_config, cluster_index); 
    if (!cluster_or.ok()) {
        LOG(FATAL) << "Could not find Cluster configuration at index " << cluster_index << ": " << cluster_or.status().message();
    }
    watzdb::ClusterConfig cluster_config = cluster_or.value();

    auto w_config_or = watzdb::ConfigUtils::GetWatzmannConfig(cluster_config, task_id);
    if (!w_config_or.ok()) {
        LOG(FATAL) << "Could not find Watzmann configuration for task_id " << task_id << ": " << w_config_or.status().message();
    }
    watzdb::WatzmannConfig watzmann_config = w_config_or.value();
    
    // Override with flags if explicitly provided
    if (absl::GetFlag(FLAGS_rpc_port) != 50061) {
        watzmann_config.mutable_rpc()->set_port(absl::GetFlag(FLAGS_rpc_port));
    }
    if (absl::GetFlag(FLAGS_web_port) != 8080) {
        watzmann_config.mutable_web()->set_port(absl::GetFlag(FLAGS_web_port));
    }
    if (absl::GetFlag(FLAGS_raft_endpoint) != "localhost:6002") {
        watzmann_config.mutable_raft()->set_raft_endpoint(absl::GetFlag(FLAGS_raft_endpoint));
    }

    // Block signals in this thread and all future threads
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &set, nullptr);

    watzdb::WatzmannServer server(watzmann_config, global_config);
    if (!absl::GetFlag(FLAGS_log_dir).empty()) {
        server.SetLogDirectory(absl::GetFlag(FLAGS_log_dir));
    }
    auto status = server.Initialize();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to initialize WatzmannServer: " << status.message();
        return 1;
    }
    
    watzdb::SystemInfo::Get().SetShutdownCallback([&server]() {
        server.Stop();
    });
    
    std::thread signal_thread([&set]() {
        int sig;
        if (sigwait(&set, &sig) == 0) {
            LOG(INFO) << "Caught signal " << sig;
            watzdb::SystemInfo::Get().Shutdown();
        }
    });
    signal_thread.detach();

    server.Run();

    return 0;
}
