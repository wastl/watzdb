#include "watzlet_server.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include "raft.pb.h"
#include "services/common/system_info.h"
#include "services/common/monitoring/metrics.h"
#include "services/common/monitoring/prometheus_http_module.h"
#include "services/common/status/system_module.h"
#include "services/common/status/raft_module.h"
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
#include "services/watzlet/watzlet_status_module.h"
#include <filesystem>

namespace watzdb {
    absl::Status WatzletRaftNode::ApplyEntry(const RaftAppLogEntry& entry) {
        // Witness nodes should not apply data mutations to RocksDB, but still keep RAFT logs.
        if (config_.is_witness) return absl::OkStatus();
        if (!service_) return absl::FailedPreconditionError("Service not set");
        rocksdb::DB* db = service_->GetDb();
        if (!db) return absl::FailedPreconditionError("DB not set");

        rocksdb::WriteOptions wo;
        rocksdb::Status s;
        switch (entry.type()) {
        case RaftAppLogEntry::PUT: {
            std::string serialized_value;
            entry.put().value().SerializeToString(&serialized_value);
            auto* cf = service_->GetOrCreateColumnFamily(entry.put().column_family());
            if (!cf) return absl::InternalError("Failed to get/create column family");
            s = db->Put(wo, cf, entry.put().key(), serialized_value);
            break;
        }
        case RaftAppLogEntry::WRITE_BATCH: {
            rocksdb::WriteBatch batch;
            auto* cf = service_->GetOrCreateColumnFamily(entry.write_batch().column_family());
            if (!cf) return absl::InternalError("Failed to get/create column family");
            for (const auto& put : entry.write_batch().puts()) {
                std::string serialized_value;
                put.value().SerializeToString(&serialized_value);
                batch.Put(cf, put.key(), serialized_value);
            }
            for (const auto& del : entry.write_batch().deletes()) {
                batch.Delete(cf, del);
            }
            s = db->Write(wo, &batch);
            break;
        }
        case RaftAppLogEntry::DELETE: {
            auto* cf = service_->GetOrCreateColumnFamily(entry.delete_().column_family());
            if (!cf) return absl::InternalError("Failed to get/create column family");
            s = db->Delete(wo, cf, entry.delete_().key());
            break;
        }
        case RaftAppLogEntry::DELETE_RANGE: {
            auto* cf = service_->GetOrCreateColumnFamily(entry.delete_range().column_family());
            if (!cf) return absl::InternalError("Failed to get/create column family");
            s = db->DeleteRange(wo, cf, entry.delete_range().start_key(), entry.delete_range().end_key());
            break;
        }
        default:
            return absl::InvalidArgumentError("Unknown commit type");
        }

        if (!s.ok()) {
            return absl::InternalError(s.ToString());
        }
        return absl::OkStatus();
    }

WatzletServer::WatzletServer(const WatzletConfig& config, const GlobalConfig& global_config) 
    : config_(config), global_config_(global_config) {}

absl::Status WatzletServer::Initialize() {
    auto& sys = SystemInfo::Get();
    sys.AddListeningPort("RPC", config_.rpc().port());
    sys.AddListeningPort("Web", config_.web().port());
    sys.SetWebPort(config_.web().port());
    sys.SetDbPath(config_.db_path());

    try {
        registry_ = std::make_shared<prometheus::Registry>();
        Metrics::Get().Initialize(registry_);
    } catch (...) {
        LOG(WARNING) << "Failed to initialize Prometheus registry";
    }

    if (config_.role() != WatzletConfig::WITNESS) {
        // Ensure db_path directory exists
        try {
            std::filesystem::create_directories(config_.db_path());
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to create directory " << config_.db_path() << ": " << e.what();
        }

        rocksdb::DB* db_raw;
        rocksdb::Options options;
        options.create_if_missing = true;

        // List existing column families so we can open them all (required by RocksDB)
        std::vector<std::string> cf_names;
        rocksdb::Status list_s = rocksdb::DB::ListColumnFamilies(options, config_.db_path(), &cf_names);
        if (!list_s.ok()) {
            // DB doesn't exist yet — open fresh
            cf_names = {rocksdb::kDefaultColumnFamilyName};
        }

        std::vector<rocksdb::ColumnFamilyDescriptor> cf_descriptors;
        for (const auto& name : cf_names) {
            cf_descriptors.emplace_back(name, rocksdb::ColumnFamilyOptions());
        }
        std::vector<rocksdb::ColumnFamilyHandle*> cf_handles_raw;
        rocksdb::Status s = rocksdb::DB::Open(options, config_.db_path(), cf_descriptors, &cf_handles_raw, &db_raw);
        if (!s.ok()) {
            LOG(ERROR) << "Failed to open RocksDB: " << s.ToString();
            return absl::InternalError("Failed to open RocksDB");
        }
        db_.reset(db_raw);
        existing_cf_handles_.clear();
        for (size_t i = 0; i < cf_names.size(); ++i) {
            if (cf_names[i] == rocksdb::kDefaultColumnFamilyName) {
                // Default CF handle is owned by the DB; delete our copy.
                delete cf_handles_raw[i];
            } else {
                existing_cf_handles_[cf_names[i]] = cf_handles_raw[i];
            }
        }
    }

    // Find our cluster
    auto loc_st = ConfigUtils::GetWatzletLocation(global_config_, config_);
    if (!loc_st.ok()) {
        return loc_st.status();
    }
    auto loc = loc_st.value();

    const auto& cluster = global_config_.clusters(loc.cluster_index);
    std::vector<std::string> wm_endpoints = ConfigUtils::GetWatzmannEndpoints(cluster);
    
    service_ = std::make_unique<WatzletServiceImpl>(
        std::move(db_), loc.shard_id, global_config_.prefix_len(),
        cluster.shards_size(), wm_endpoints, loc.cluster_index, config_.role(), loc.watzlet_index);
    if (!existing_cf_handles_.empty()) {
        service_->SetColumnFamilyHandles(existing_cf_handles_);
        existing_cf_handles_.clear();
    }
    
    if (!config_.hostname().empty()) service_->SetHostname(config_.hostname());
    service_->SetRpcPort(config_.rpc().port());
    service_->SetWebPort(config_.web().port());
    if (config_.heartbeat_interval_sec() > 0) service_->SetHeartbeatInterval(config_.heartbeat_interval_sec());
    
    if (config_.has_cache()) {
        service_->SetCacheConfig(config_.cache());
        // Use true as default if not explicitly set to false
        bool enabled = !config_.cache().has_enabled() || config_.cache().enabled();
        if (enabled) {
            service_->SetRowCacheSizeMB(config_.cache().max_size_mb());
        }
    } else {
        // Default: enabled with 64MB if no cache config provided
        CacheConfig default_cache;
        default_cache.set_enabled(true);
        default_cache.set_max_size_mb(64);
        service_->SetCacheConfig(default_cache);
        service_->SetRowCacheSizeMB(64);
    }

    // Set max concurrency from config or default
    if (config_.rpc().max_concurrency() > 0) {
        service_->SetMaxConcurrency(config_.rpc().max_concurrency());
    } else {
        service_->SetMaxConcurrency(200); // Default for Watzlet (usually higher than Watzup)
    }

    if (registry_) {
        service_->SetRegistry(registry_);
    }

    if (config_.has_raft() && !config_.raft().raft_endpoint().empty()) {
        // Watzlet cluster is formed out of the watzlet tasks with the same shard id in the same cluster; node id is the watzlet index
        auto loc2 = ConfigUtils::GetWatzletLocation(global_config_, config_).value();
        raft::RaftConfig raft_cfg = raft::CreateRaftConfig(absl::StrFormat("Watzlet_S%d", loc2.shard_id), loc2.watzlet_index, config_.raft());
        raft_cfg.registry = registry_;
        raft_cfg.is_witness = (config_.role() == WatzletConfig::WITNESS);
        raft_node_ = std::make_unique<WatzletRaftNode>(raft_cfg, service_.get());
        service_->SetRaftNode(raft_node_.get());
        // NOTE: raft_node_->Initialize() is deferred to Run() so that RegisterRaftWithBuilder
        // can be called on the shared gRPC ServerBuilder before listen() is invoked.
        // This prevents the Raft transport from starting its own gRPC server on the same port.
    }

    http_server_ = std::make_unique<HttpServer>("Watzlet Status", config_.web());
    if (registry_) {
        http_server_->RegisterModule(std::make_shared<PrometheusHttpModule>(registry_));
    }

    auto status_pages = std::make_shared<StatusHttpModule>("Watzlet Status");
    status_pages->AddModule(std::make_shared<SystemStatusModule>(config_));
    status_pages->AddModule(std::make_shared<WatzletStatusModule>(service_.get()));
    status_pages->AddModule(std::make_shared<StorageStatusModule>());
    status_pages->AddModule(std::make_shared<MonitoringStatusModule>());
    status_pages->AddModule(std::make_shared<ThreadsStatusModule>());
    if (raft_node_) status_pages->AddModule(std::make_shared<RaftStatusModule>());
    status_pages->AddModule(std::make_shared<RpcStatusModule>());
    status_pages->AddModule(std::make_shared<LogStatusModule>());
    http_server_->RegisterModule(status_pages);

    return absl::OkStatus();
}

WatzletServer::~WatzletServer() {
    Stop();
}

void WatzletServer::Run() {
    running_ = true;
    http_server_->Start();
    SystemInfo::SetThreadName("watzlet");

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
        builder.SetMaxReceiveMessageSize(1024 * 1024 * 100);
        builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, 5000);
        builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        // Enable gRPC Health Checking
        grpc::EnableDefaultHealthCheckService(true);
        // Register application services
        builder.RegisterService(service_.get());
        // Register RAFT transport on the same server (same port).
        // Must be done before Initialize() so the Raft listener uses the shared server.
        if (raft_node_) {
            raft_node_->RegisterRaftWithBuilder(builder);
            auto raft_status = raft_node_->Initialize();
            if (!raft_status.ok()) {
                LOG(ERROR) << "Failed to initialize RaftNode: " << raft_status.message();
                return;
            }
            raft_node_->UpdateParticipants();
        }
        grpc_server_ = builder.BuildAndStart();
        if (grpc_server_ && selected_port != 0) break;
        
        if (grpc_server_) {
            grpc_server_->Shutdown();
            grpc_server_.reset();
        }

        LOG(WARNING) << "Failed to start gRPC server on port " << config_.rpc().port() << ", retry " << retry + 1;
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    if (!grpc_server_) {
        LOG(FATAL) << "Failed to start gRPC server on port " << config_.rpc().port() << " after multiple attempts.";
    }
    LOG(INFO) << "Watzlet gRPC server successfully started and listening on 0.0.0.0:" << config_.rpc().port();
    LOG(INFO) << "Watzlet Web interface listening on port " << config_.web().port();
    LOG(INFO) << "Watzlet Raft server successfully started an listening on " << config_.raft().raft_endpoint();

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
        std::thread([this]() {
            SystemInfo::SetThreadName("raft-join");
            std::this_thread::sleep_for(std::chrono::seconds(3));

            // Determine our location and pick watzlet[0] in the same shard as the join target
            auto loc_res = ConfigUtils::GetWatzletLocation(global_config_, config_);
            if (!loc_res.ok()) {
                LOG(ERROR) << "Watzlet join: cannot determine location: " << loc_res.status().message();
                return;
            }
            auto loc = loc_res.value();
            const auto& cluster = global_config_.clusters(loc.cluster_index);
            if (cluster.shards(loc.shard_id).watzlet_size() == 0) return;
            const auto& first_wl = cluster.shards(loc.shard_id).watzlet(0);
            std::string host = first_wl.hostname().empty() ? "127.0.0.1" : first_wl.hostname();
            std::string target = absl::StrFormat("%s:%d", host, first_wl.rpc().port());

            int32_t node_id = raft_node_->GetConfig().node_id;
            LOG(INFO) << "Watzlet " << node_id << " attempting to join shard via " << target;

            std::shared_ptr<grpc::Channel> channel;
            int backoff_sec = 2;
            for (int i = 0; i < 20 && running_; ++i) {
                if (!channel) {
                    grpc::ChannelArguments args;
                    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
                    args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
                    args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
                    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
                    std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
                    interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());
                    channel = grpc::experimental::CreateCustomChannelWithInterceptors(
                        target, grpc::InsecureChannelCredentials(), args, std::move(interceptors));
                }
                // Recreate channel if it is in bad state
                auto st = channel->GetState(true);
                if (st == GRPC_CHANNEL_SHUTDOWN || st == GRPC_CHANNEL_TRANSIENT_FAILURE) {
                    channel.reset();
                    continue;
                }

                auto stub = Watzlet::NewStub(channel);
                JoinClusterRequest req;
                req.set_server_id(node_id);
                req.set_endpoint(config_.raft().raft_endpoint());
                JoinClusterResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
                auto status = stub->JoinCluster(&context, req, &resp);
                if (status.ok() && resp.status().code() == Status::OK) {
                    LOG(INFO) << "Watzlet " << node_id << " successfully joined shard cluster";
                    break;
                }
                LOG(WARNING) << "Watzlet " << node_id << " failed to join shard (attempt " << i + 1 << "): "
                             << (status.ok() ? resp.status().message() : status.error_message());
                std::this_thread::sleep_for(std::chrono::seconds(backoff_sec));
                backoff_sec = std::min(backoff_sec + 1, 10);
            }
        }).detach();
    }

    grpc_server_->Wait();
}

void WatzletServer::Stop() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) return;
    
    LOG(INFO) << "WatzletServer stopping...";
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    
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
    LOG(INFO) << "WatzletServer stopped.";
}

bool WatzletServer::IsHealthy() const {
    if (!running_) return false;
    if (!grpc_server_) return false;
    if (raft_node_) {
        return raft_node_->isHealthy();
    }
    return true;
}

void WatzletServer::SetLogDirectory(const std::string& log_dir) {
    if (http_server_) {
        http_server_->SetLogDirectory(log_dir);
    }
    if (!log_dir.empty()) {
        std::string rpc_log = (std::filesystem::path(log_dir) / "rpc.log").string();
        rpc_log_sink_ = std::make_unique<FileLogSink>(rpc_log);
    }
}

} // namespace watzdb
