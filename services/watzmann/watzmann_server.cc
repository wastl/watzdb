#include "watzmann_server.h"
#include <fstream>
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <chrono>
#include "raft.pb.h"
#include "services/common/system_info.h"
#include "services/common/monitoring/metrics.h"
#include "services/common/status/system_module.h"
#include "services/common/status/raft_module.h"
#include "services/watzmann/cluster_status_module.h"
#include "services/common/status/rpc_module.h"
#include "services/common/status/log_module.h"
#include "services/common/status/threads_module.h"
#include "services/common/status/storage_module.h"
#include "services/common/status/monitoring_module.h"
#include "services/common/status/status_http_module.h"
#include "services/common/raft/raft_node.h"
#include "services/common/config/config_utils.h"
#include "services/common/interceptor/interceptor.h"
#include "services/common/interceptor/rpc_log_interceptor.h"
#include <filesystem>
#include "services/common/monitoring/prometheus_http_module.h"

namespace watzdb {
    WatzmannServer::WatzmannServer(const WatzmannConfig& config, const GlobalConfig& global_config)
        : config_(config), global_config_(global_config) {
    }

    absl::Status WatzmannServer::Initialize() {
        auto& sys = SystemInfo::Get();
        sys.AddListeningPort("RPC", config_.rpc().port());
        sys.AddListeningPort("Web", config_.web().port());
        sys.SetWebPort(config_.web().port());

        try {
            registry_ = std::make_shared<prometheus::Registry>();
            Metrics::Get().Initialize(registry_);
        } catch (...) {
            LOG(WARNING) << "Failed to initialize Prometheus registry";
        }

        // Default to first cluster for prefix_len and shard count if multiple clusters exist
        int32_t prefix_len = global_config_.prefix_len();

        // Find our cluster
        auto node_id_st = ConfigUtils::GetNodeId(global_config_, config_);
        if (!node_id_st.ok()) {
            return node_id_st.status();
        }
        auto node_id = node_id_st.value();

        const auto& cluster = global_config_.clusters(node_id.cluster_index);
        int32_t num_shards = cluster.shards_size();
        service_ = std::make_unique<WatzmannServiceImpl>(prefix_len, num_shards);

        if (config_.has_raft() && !config_.raft().raft_endpoint().empty()) {
            raft::RaftConfig raft_cfg = raft::CreateRaftConfig(absl::StrFormat("Watzmann_C%d", node_id.cluster_index),
                                                               node_id.task_index, config_.raft());
            raft_cfg.registry = registry_;
            raft_cfg.auto_forwarding = true;
            // For Watzmann, we can use a smaller snapshot threshold because registrations are frequent
            // and each one replaces the previous one for the same task. This keeps the RAFT log small.
            if (config_.raft().snapshot_threshold() <= 0) {
                raft_cfg.snapshot_threshold = 100;
            }
            raft_node_ = std::make_unique<WatzmannRaftNode>(raft_cfg, service_.get());
            service_->SetRaftNode(raft_node_.get());
            auto status = raft_node_->Initialize();
            if (!status.ok()) {
                LOG(ERROR) << "Failed to initialize RaftNode: " << status.message();
                return status;
            }
            // Update participants list for status UI
            raft_node_->UpdateParticipants();
        }

        http_server_ = std::make_unique<HttpServer>("Watzmann Status", config_.web());
        if (registry_) {
            http_server_->RegisterModule(std::make_shared<PrometheusHttpModule>(registry_));
        }
        auto status_pages = std::make_shared<StatusHttpModule>("Watzmann Status");
        status_pages->AddModule(std::make_shared<SystemStatusModule>(config_));
        status_pages->AddModule(std::make_shared<StorageStatusModule>());
        status_pages->AddModule(std::make_shared<MonitoringStatusModule>());
        status_pages->AddModule(std::make_shared<ThreadsStatusModule>());
        status_pages->AddModule(std::make_shared<ClusterStatusModule>(service_.get()));
        if (raft_node_) {
            status_pages->AddModule(std::make_shared<RaftStatusModule>());
        }
        status_pages->AddModule(std::make_shared<RpcStatusModule>());
        status_pages->AddModule(std::make_shared<LogStatusModule>());
        http_server_->RegisterModule(status_pages);

        return absl::OkStatus();
    }

    WatzmannServer::~WatzmannServer() {
        Stop();
    }

    void WatzmannServer::Run() {
        running_ = true;
        http_server_->Start();
        SystemInfo::SetThreadName("watzmann");
        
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
            builder.AddListeningPort(absl::StrFormat("0.0.0.0:%d", config_.rpc().port()),
                                     grpc::InsecureServerCredentials(), &selected_port);
            builder.SetMaxReceiveMessageSize(1024 * 1024 * 100);
            builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, 60000);
            builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 20000);
            builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, 30000);
            builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
            // Enable gRPC Health Checking
            grpc::EnableDefaultHealthCheckService(true);
            // Register application services
            builder.RegisterService(service_.get());
            // Register RAFT transport on the same server (same port) so that all gRPC is unified
            if (raft_node_) {
                raft_node_->RegisterRaftWithBuilder(builder);
            }
            grpc_server_ = builder.BuildAndStart();

            if (grpc_server_ && selected_port != 0) break;

            if (grpc_server_) {
                grpc_server_->Shutdown();
                grpc_server_.reset();
            }

            LOG(WARNING) << "Failed to start Watzmann gRPC server on port " << config_.rpc().port() << ", retry " << retry + 1;
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        if (!grpc_server_) {
            LOG(FATAL) << "Failed to start Watzmann gRPC server on port " << config_.rpc().port() << " after multiple attempts.";
        }
        LOG(INFO) << "Watzmann gRPC server successfully started and listening on 0.0.0.0:" << config_.rpc().port();
        LOG(INFO) << "Watzmann Web interface listening on port " << config_.web().port();
        LOG(INFO) << "Watzmann Raft server successfully started an listening on " << config_.raft().raft_endpoint();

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

        if (config_.has_raft() && raft_node_ && raft_node_->GetConfig().node_id > 0) {
            std::thread([this, node_id = raft_node_->GetConfig().node_id]() {
                SystemInfo::SetThreadName("raft-join");
                std::this_thread::sleep_for(std::chrono::seconds(5)); // Give node 0 some time to start

                // Find cluster config
                auto node_id_st = ConfigUtils::GetNodeId(global_config_, config_);
                if (!node_id_st.ok()) {
                    LOG(ERROR) << "Could not find node id for raft join: " << node_id_st.status().message();
                    return;
                }
                const auto& cluster = global_config_.clusters(node_id_st.value().cluster_index);
                
                // Always try to join via node 0
                if (cluster.watzmann_size() == 0) return;
                const auto& first_w = cluster.watzmann(0);
                std::string target = absl::StrFormat("%s:%d", first_w.hostname(), first_w.rpc().port());
                
                LOG(INFO) << "Watzmann " << node_id << " attempting to join cluster via " << target;
                for (int i = 0; i < 20 && running_; ++i) {
                    std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
                    interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());
                    auto channel = grpc::experimental::CreateCustomChannelWithInterceptors(
                        target, grpc::InsecureChannelCredentials(), grpc::ChannelArguments(), std::move(interceptors));
                    auto stub = Watzmann::NewStub(channel);
                    WatzmannJoinClusterRequest req;
                    req.set_server_id(node_id);
                    req.set_endpoint(config_.raft().raft_endpoint());
                    WatzmannJoinClusterResponse resp;
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
                    auto status = stub->JoinCluster(&context, req, &resp);
                    if (status.ok() && resp.status().code() == Status::OK) {
                        LOG(INFO) << "Watzmann " << node_id << " successfully joined cluster";
                        break;
                    }
                    LOG(WARNING) << "Watzmann " << node_id << " failed to join cluster (attempt " << i + 1 << "): "
                             << (status.ok() ? resp.status().message() : status.error_message());
                    std::this_thread::sleep_for(std::chrono::seconds(5));
                }
            }).detach();
        }

        grpc_server_->Wait();
    }

    void WatzmannServer::Stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false))
            return;

        LOG(INFO) << "WatzmannServer stopping...";

        if (grpc_server_) {
            LOG(INFO) << "Shutting down gRPC server...";
            grpc_server_->Shutdown();
        }

        if (raft_node_) {
            LOG(INFO) << "Shutting down RAFT...";
            raft_node_.reset();
        }

        if (http_server_) {
            LOG(INFO) << "Stopping HTTP server...";
            http_server_->Stop();
        }
        LOG(INFO) << "WatzmannServer stopped.";
    }

    bool WatzmannServer::IsHealthy() const {
        if (!running_) return false;
        if (!grpc_server_) return false;
        if (raft_node_) {
            return raft_node_->isHealthy();
        }
        return true;
    }

    void WatzmannServer::SetLogDirectory(const std::string& log_dir) {
        if (http_server_) {
            http_server_->SetLogDirectory(log_dir);
        }
        if (!log_dir.empty()) {
            std::string rpc_log = (std::filesystem::path(log_dir) / "rpc.log").string();
            rpc_log_sink_ = std::make_unique<FileLogSink>(rpc_log);
        }
    }
} // namespace watzdb
