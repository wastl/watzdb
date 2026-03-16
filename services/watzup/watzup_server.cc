#include "watzup_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/monitoring/metrics.h"
#include "services/common/status/system_module.h"
#include "services/watzup/watzup_status_module.h"
#include "services/watzup/query_status_module.h"
#include "services/watzup/sql_query_status_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"
#include "services/common/status/threads_module.h"
#include "services/common/status/storage_module.h"
#include "services/common/status/monitoring_module.h"
#include "services/common/status/status_http_module.h"
#include "services/common/interceptor/interceptor.h"
#include "services/common/interceptor/rpc_log_interceptor.h"
#include <filesystem>
#include "services/watzup/watzup_rest_service.h"
#include "services/common/monitoring/prometheus_http_module.h"

#include "services/common/config/config_utils.h"
#include "services/common/raft/raft_config.h"
#include "services/common/status/raft_module.h"
#include <cstdint>

namespace watzdb {

WatzupServer::WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config)
    : config_(config), global_config_(global_config) {}

absl::Status WatzupServer::Initialize() {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc().port());
    sys.AddListeningPort("Web", config_.web().port());
    sys.SetWebPort(config_.web().port());

    try {
        registry_ = std::make_shared<prometheus::Registry>();
        Metrics::Get().Initialize(registry_);
    } catch (...) {}

    // Get cluster_id and watzup_id by finding our config in the global list.
    // We favor the watzup_id if it's already been set (e.g., from pod_name flags).
    int32_t cluster_id = -1;
    int32_t watzup_id = -1;
    
    // Try to find the cluster and validate the watzup_id if we have one.
    // If we don't have an ID, we'll try to find it by port, but that's ambiguous in K8s.
    for (int i = 0; i < global_config_.clusters_size(); ++i) {
        const auto& cluster = global_config_.clusters(i);
        // If we have multiple clusters, we might need a cluster_id flag too.
        // For now, assume cluster 0 or the one containing our watzup_id/port.
        
        // If we can derive the watzup_id from the pod hostname (StatefulSet), use it.
        int32_t derived_id = -1;
        {
            char hn[256];
            if (gethostname(hn, sizeof(hn)) == 0) {
                std::string pod_name = hn;
                size_t last_dash = pod_name.find_last_of('-');
                if (last_dash != std::string::npos) {
                    try {
                        derived_id = std::stoi(pod_name.substr(last_dash + 1));
                    } catch (...) {}
                }
            }
        }
        if (derived_id >= 0 && derived_id < cluster.watzup_size()) {
            cluster_id = i;
            watzup_id = derived_id;
            break;
        }

        // Fallback: search by port (ambiguous if all instances use the same port).
        for (int j = 0; j < cluster.watzup_size(); ++j) {
            const auto& w = cluster.watzup(j);
            if (w.rpc().port() == config_.rpc().port()) {
                cluster_id = i;
                watzup_id = j;
                break;
            }
        }
        if (cluster_id != -1) break;
    }

    if (cluster_id == -1) {
        return absl::NotFoundError("Could not find this Watzup configuration in global config");
    }

    service_ = std::make_unique<WatzupProxyImpl>(cluster_id, global_config_);
    service_->SetRpcPort(config_.rpc().port());
    service_->SetWebPort(config_.web().port());
    if (watzup_id != -1) service_->SetWatzupId(watzup_id);
    if (config_.heartbeat_interval_sec() > 0) service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    
    if (config_.has_cache()) {
        service_->SetCacheConfig(config_.cache());
        // Use true as default if not explicitly set to false
        bool enabled = !config_.cache().has_enabled() || config_.cache().enabled();
        if (enabled) {
            service_->SetCacheSizeMB(config_.cache().max_size_mb());
        }
    } else {
        // Default: enabled with 64MB if no cache config provided
        CacheConfig default_cache;
        default_cache.set_enabled(true);
        default_cache.set_max_size_mb(64);
        service_->SetCacheConfig(default_cache);
        service_->SetCacheSizeMB(64);
    }

    // Set max concurrency from config or default
    if (config_.rpc().max_concurrency() > 0) {
        service_->SetMaxConcurrency(config_.rpc().max_concurrency());
    } else {
        service_->SetMaxConcurrency(100); // Default for Watzup
    }

    if (registry_) {
        service_->SetRegistry(registry_);
    }
    
    std::string wm_url;
    if (global_config_.clusters(cluster_id).watzmann_size() > 0) {
        wm_url = absl::StrFormat("http://%s", ConfigUtils::GetWatzmannEndpoints(global_config_.clusters(cluster_id))[0]);
        sys.SetWatzmannUrl(wm_url);
    }

    http_server_ = std::make_unique<HttpServer>("Watzup Status", config_.web());
    if (registry_) {
        http_server_->RegisterModule(std::make_shared<PrometheusHttpModule>(registry_));
    }
    auto status_pages = std::make_shared<StatusHttpModule>("Watzup Status");
    status_pages->AddModule(std::make_shared<SystemStatusModule>(config_));
    status_pages->AddModule(std::make_shared<StorageStatusModule>());
    status_pages->AddModule(std::make_shared<MonitoringStatusModule>());
    status_pages->AddModule(std::make_shared<ThreadsStatusModule>());
    status_pages->AddModule(std::make_shared<WatzupStatusModule>(std::to_string(cluster_id), wm_url));
    status_pages->AddModule(std::make_shared<QueryStatusModule>(service_.get()));
    status_pages->AddModule(std::make_shared<SqlQueryStatusModule>(service_.get()));
    status_pages->AddModule(std::make_shared<RpcStatusModule>());
    status_pages->AddModule(std::make_shared<LogStatusModule>());
    http_server_->RegisterModule(status_pages);

    rest_service_ = std::make_shared<WatzupRestService>(service_.get());
    http_server_->RegisterModule(rest_service_);

    if (config_.has_raft() && !config_.raft().raft_endpoint().empty()) {
        int32_t node_id = config_.watzup_index() > 0 ? config_.watzup_index() : watzup_id;
        if (node_id < 0) node_id = 0;
        raft::RaftConfig raft_cfg = raft::CreateRaftConfig(
            absl::StrFormat("Watzup_%d", node_id), node_id, config_.raft());
        raft_cfg.registry = registry_;
        raft_node_ = std::make_unique<raft::RaftNode>(raft_cfg);
        service_->SetRaftNode(raft_node_.get());
        status_pages->AddModule(std::make_shared<RaftStatusModule>());
    }

    service_->TriggerReport();
    return absl::OkStatus();
}

WatzupServer::~WatzupServer() {
    Stop();
}

void WatzupServer::Run() {
    running_ = true;
    http_server_->Start();
    SystemInfo::SetThreadName("watzup");

    std::thread([this]() {
        SystemInfo::SetThreadName("metrics");
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }).detach();

    // Attempt to start with retries to handle transient port conflicts or slow interface readiness
    for (int retry = 0; retry < 5; ++retry) {
        grpc::ServerBuilder builder;
        {
            std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> creators;
            creators.push_back(std::make_unique<TracingInterceptorFactory>());
            if (rpc_log_sink_) {
                creators.push_back(std::make_unique<RpcLogInterceptorFactory>(rpc_log_sink_.get()));
            }
            builder.experimental().SetInterceptorCreators(std::move(creators));
        }
        int selected_port = 0;
        builder.AddListeningPort(absl::StrFormat("[::]:%d", config_.rpc().port()), grpc::InsecureServerCredentials(), &selected_port);
        // Enable gRPC Health Checking
        grpc::EnableDefaultHealthCheckService(true);
        builder.RegisterService(service_.get());

        if (raft_node_) raft_node_->RegisterRaftWithBuilder(builder);
        grpc_server_ = builder.BuildAndStart();
        if (grpc_server_ && selected_port != 0) break;

        if (grpc_server_) {
            grpc_server_->Shutdown();
            grpc_server_.reset();
        }

        LOG(WARNING) << "Failed to start Watzup gRPC server on port " << config_.rpc().port() << ", retry " << retry + 1;
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    if (!grpc_server_) {
        LOG(ERROR) << "Failed to start Watzup gRPC server on port " << config_.rpc().port() << " after multiple attempts.";
        return;
    }
    if (raft_node_) {
        auto st = raft_node_->Initialize();
        if (!st.ok()) {
            LOG(ERROR) << "Failed to initialize Watzup Raft node: " << st.message();
        }
    }
    LOG(INFO) << "Watzup gRPC server successfully started and listening on 0.0.0.0:" << config_.rpc().port();
    LOG(INFO) << "Watzup Web interface listening on port " << config_.web().port();

    // Health check background updater
    std::thread([this]() {
        SystemInfo::SetThreadName("health-upd");
        auto* health_service = grpc_server_->GetHealthCheckService();
        if (health_service) {
            while (running_) {
                bool healthy = IsHealthy();
                health_service->SetServingStatus(healthy);
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
        }
    }).detach();

    grpc_server_->Wait();
}

void WatzupServer::Stop() {
    if (!running_) return;
    running_ = false;
    if (raft_node_) {
        auto st = raft_node_->Shutdown();
        if (!st.ok()) {
            LOG(ERROR) << "Failed to shutdown Watzup Raft node: " << st.message();
        }
    }
    if (grpc_server_) grpc_server_->Shutdown();
    if (http_server_) http_server_->Stop();
    LOG(INFO) << "WatzupServer stopped.";
}

bool WatzupServer::IsHealthy() const {
    if (!running_) return false;
    if (!service_) return false;
    return service_->IsConnected();
}

void WatzupServer::SetLogDirectory(const std::string& log_dir) {
    if (http_server_) {
        http_server_->SetLogDirectory(log_dir);
    }
    if (!log_dir.empty()) {
        std::string rpc_log = (std::filesystem::path(log_dir) / "rpc.log").string();
        rpc_log_sink_ = std::make_unique<FileLogSink>(rpc_log);
    }
}

} // namespace watzdb
