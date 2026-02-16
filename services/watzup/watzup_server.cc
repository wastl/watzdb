#include "watzup_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "services/common/metrics.h"
#include "services/common/status/system_module.h"
#include "services/common/status/watzup_module.h"
#include "services/common/status/query_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"

namespace watzdb {

WatzupServer::WatzupServer(const WatzupConfig& config, const GlobalConfig& global_config)
    : config_(config), global_config_(global_config) {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc_port());
    sys.AddListeningPort("Web", config_.web_port());
    if (config_.prom_port() > 0) sys.AddListeningPort("Prometheus", config_.prom_port());

    if (config_.prom_port() > 0) {
        try {
            exposer_ = std::make_unique<prometheus::Exposer>(absl::StrFormat("0.0.0.0:%d", config_.prom_port()));
            registry_ = std::shared_ptr<prometheus::Registry>(new prometheus::Registry(), [](prometheus::Registry*){}); 
            // We should use a shared_ptr but the existing code was passing raw pointer to Initialize.
            // Let's just create it.
            registry_ = std::make_shared<prometheus::Registry>();
            exposer_->RegisterCollectable(registry_);
            Metrics::Get().Initialize(registry_);
        } catch (...) {}
    }

    service_ = std::make_unique<WatzupProxyImpl>(config_.cluster_id(), global_config_);
    service_->SetRpcPort(config_.rpc_port());
    service_->SetWebPort(config_.web_port());
    service_->SetPromPort(config_.prom_port());
    service_->SetWatzupId(config_.watzup_id());
    if (config_.heartbeat_interval_sec() > 0) service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    if (!config_.public_addr().empty()) service_->SetPublicAddr(config_.public_addr());
    
    sys.SetPrometheusPort(config_.prom_port());
    std::string wm_url;
    for (const auto& cluster : global_config_.clusters()) {
        if (cluster.cluster_id() == config_.cluster_id() && cluster.watzmann_endpoints_size() > 0) {
            wm_url = absl::StrFormat("http://%s", cluster.watzmann_endpoints(0));
            sys.SetWatzmannUrl(wm_url);
            break;
        }
    }

    status_server_ = std::make_unique<StatusServerBase>("Watzup Status", config_.web_port(), config_);
    status_server_->AddModule(std::make_shared<SystemStatusModule>(config_));
    status_server_->AddModule(std::make_shared<WatzupStatusModule>(config_.cluster_id(), wm_url));
    status_server_->AddModule(std::make_shared<QueryStatusModule>(service_.get()));
    status_server_->AddModule(std::make_shared<RpcStatusModule>());
    status_server_->AddModule(std::make_shared<LogStatusModule>());

    service_->TriggerReport();
}

WatzupServer::~WatzupServer() {
    Stop();
}

void WatzupServer::Run() {
    running_ = true;
    status_server_->Start();

    std::thread([this]() {
        while (running_) {
            Metrics::Get().UpdateProcessMetrics();
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }).detach();

    grpc::ServerBuilder builder;
    builder.AddListeningPort(absl::StrFormat("0.0.0.0:%d", config_.rpc_port()), grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());
    grpc_server_ = builder.BuildAndStart();
    grpc_server_->Wait();
}

void WatzupServer::Stop() {
    if (!running_) return;
    running_ = false;
    if (grpc_server_) grpc_server_->Shutdown();
    if (status_server_) status_server_->Stop();
}

} // namespace watzdb
