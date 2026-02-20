#include "watzup_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/monitoring/metrics.h"
#include "services/common/status/system_module.h"
#include "services/watzup/watzup_status_module.h"
#include "services/watzup/query_status_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"
#include "services/common/status/threads_module.h"
#include "services/common/status/storage_module.h"
#include "services/common/status/monitoring_module.h"
#include "services/common/status/status_http_module.h"
#include "services/common/interceptor/interceptor.h"
#include "services/watzup/watzup_rest_service.h"
#include "services/common/monitoring/prometheus_http_module.h"

#include "services/common/config/config_utils.h"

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

    // Get cluster_id and watzup_id by finding our config in the global list
    int32_t cluster_id = -1;
    int32_t watzup_id = -1;
    for (int i = 0; i < global_config_.clusters_size(); ++i) {
        for (int j = 0; j < global_config_.clusters(i).watzup_size(); ++j) {
            const auto& w = global_config_.clusters(i).watzup(j);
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
    status_pages->AddModule(std::make_shared<RpcStatusModule>());
    status_pages->AddModule(std::make_shared<LogStatusModule>());
    http_server_->RegisterModule(status_pages);

    rest_service_ = std::make_shared<WatzupRestService>(service_.get());
    http_server_->RegisterModule(rest_service_);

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
            builder.experimental().SetInterceptorCreators(std::move(creators));
        }
        int selected_port = 0;
        builder.AddListeningPort(absl::StrFormat("[::]:%d", config_.rpc().port()), grpc::InsecureServerCredentials(), &selected_port);
        builder.RegisterService(service_.get());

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
    LOG(INFO) << "Watzup gRPC server successfully started and listening on 0.0.0.0:" << config_.rpc().port();
    LOG(INFO) << "Watzup Web interface listening on port " << config_.web().port();
    grpc_server_->Wait();
}

void WatzupServer::Stop() {
    if (!running_) return;
    running_ = false;
    if (grpc_server_) grpc_server_->Shutdown();
    if (http_server_) http_server_->Stop();
}

} // namespace watzdb
