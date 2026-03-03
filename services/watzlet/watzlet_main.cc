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
#include "services/common/config/config_utils.h"
#include "watzlet_server.h"

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");
ABSL_FLAG(int32_t, rpc_port, 50051, "Port to listen on");
ABSL_FLAG(int32_t, web_port, 8082, "HTTP port to listen on");
ABSL_FLAG(std::string, db_path, "/tmp/watzlet_db", "Path to RocksDB");
ABSL_FLAG(int32_t, shard_id, 0, "Shard ID of this watzlet");
ABSL_FLAG(int32_t, watzlet_index, 0, "Index of this watzlet within the shard");
ABSL_FLAG(int32_t, cluster_id, 0, "Cluster index to use from GlobalConfig (0-based)");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6001", "RAFT endpoint");
ABSL_FLAG(std::string, watzmann_addr, "", "Address of Watzmann for reporting");
ABSL_FLAG(int32_t, heartbeat_interval, 5, "Heartbeat interval in seconds");
ABSL_FLAG(std::string, public_addr, "", "Public address (host:port) to report");
ABSL_FLAG(std::string, log_dir, "", "Directory to store log files");
ABSL_FLAG(std::string, pod_name, "", "Kubernetes pod name to derive shard_id and watzlet_index from");
ABSL_FLAG(int32_t, replicas_per_shard_group, 0, "Total number of watzlets per shard (replicas + witnesses)");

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
    
    // Derive shard_id and watzlet_index from pod_name if provided
    if (!absl::GetFlag(FLAGS_pod_name).empty() && 
        absl::GetFlag(FLAGS_shard_id) == 0 && absl::GetFlag(FLAGS_watzlet_index) == 0 &&
        absl::GetFlag(FLAGS_replicas_per_shard_group) > 0) {
        
        std::string pod_name = absl::GetFlag(FLAGS_pod_name);
        size_t last_dash = pod_name.find_last_of('-');
        if (last_dash != std::string::npos) {
            try {
                int32_t task_id = std::stoi(pod_name.substr(last_dash + 1));
                int32_t n = absl::GetFlag(FLAGS_replicas_per_shard_group);
                absl::SetFlag(&FLAGS_shard_id, task_id / n);
                absl::SetFlag(&FLAGS_watzlet_index, task_id % n);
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
        std::string log_file = absl::StrFormat("%s/watzlet.log", log_dir);
        watzdb::SystemInfo::Get().SetLogFile(log_file);
        sink = std::make_unique<FileLogSink>(log_file);
        absl::AddLogSink(sink.get());
        absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfo);
    }
    absl::InitializeLog();

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);

    if (config_path.empty()) {
        LOG(FATAL) << "Config path is empty, Watzlet requires GlobalConfig";
    } else {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(FATAL) << "Failed to parse config from " << config_path;
        }
    }

    int32_t shard_id = absl::GetFlag(FLAGS_shard_id);
    int32_t watzlet_index = absl::GetFlag(FLAGS_watzlet_index);
    int32_t cluster_index = absl::GetFlag(FLAGS_cluster_id);
    
    auto cluster_or = watzdb::ConfigUtils::GetClusterConfig(global_config, cluster_index); 
    if (!cluster_or.ok()) {
        LOG(FATAL) << "Could not find Cluster configuration at index " << cluster_index << ": " << cluster_or.status().message();
    }
    watzdb::ClusterConfig cluster_config = cluster_or.value();

    auto w_config_or = watzdb::ConfigUtils::GetWatzletConfig(cluster_config, shard_id, watzlet_index);
    if (!w_config_or.ok()) {
        LOG(FATAL) << "Could not find Watzlet configuration for shard_id " << shard_id << " and watzlet_index " << watzlet_index << ": " << w_config_or.status().message();
    }
    watzdb::WatzletConfig watzlet_config = w_config_or.value();
    
    if (absl::GetFlag(FLAGS_rpc_port) != 50051) {
        watzlet_config.mutable_rpc()->set_port(absl::GetFlag(FLAGS_rpc_port));
    }
    if (absl::GetFlag(FLAGS_web_port) != 8082) {
        watzlet_config.mutable_web()->set_port(absl::GetFlag(FLAGS_web_port));
    }
    
    // Block signals in this thread and all future threads
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &set, nullptr);

    watzdb::WatzletServer server(watzlet_config, global_config);
    if (!absl::GetFlag(FLAGS_log_dir).empty()) {
        server.SetLogDirectory(absl::GetFlag(FLAGS_log_dir));
    }
    auto status = server.Initialize();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to initialize WatzletServer: " << status.message();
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
