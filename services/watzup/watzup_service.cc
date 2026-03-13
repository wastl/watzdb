#include "watzup_service.h"
#include "build_version.h"
#include "absl/log/log.h"
#include "services/common/monitoring/metrics.h"
#include <google/protobuf/text_format.h>
#include "absl/strings/str_format.h"
#include <algorithm>
#include <random>
#include <chrono>
#include <unistd.h>
#include <thread>
#include <grpcpp/grpcpp.h>
#include "services/common/net_util.h"
#include "services/common/config/config_utils.h"
#include "services/common/interceptor/interceptor.h"
#include "services/watzup/sql_engine.h"
#include "services/common/sql/SqlEngine.h"

namespace watzdb {

static void RecordProxyRpc(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res, const std::string& column_family = "") {
    std::string req_text, res_text;
    google::protobuf::TextFormat::Printer printer;
    if (req) printer.PrintToString(*req, &req_text);
    if (res) printer.PrintToString(*res, &res_text);
    Metrics::Get().RecordRpc("WatzupProxy", method, status, latency_ms, true, column_family);
}

WatzupProxyImpl::WatzupProxyImpl(int32_t local_cluster_id, const GlobalConfig& config)
    : local_cluster_id_(local_cluster_id), config_(config), task_uuid_(GenerateUuid()) {

    // Initialize persistent SQL engine
    sql_backend_ = std::make_unique<WatzupStorageBackend>(this);
    sql_engine_ = std::make_unique<sql::SqlEngine>(sql_backend_.get());

    // Default cache size: 100MB
    proxy_cache_ = std::make_unique<ProxyCache>(100 * 1024 * 1024);
    proxy_cache_->insertion_policy().set_cardinality(100000);
    
    // Initialize clusters with target endpoints; channels are created lazily
    for (int i = 0; i < config_.clusters_size(); ++i) {
        auto stubs = std::make_unique<ClusterStubs>();
        const auto& cluster = config_.clusters(i);
        stubs->watzmann_endpoints = ConfigUtils::GetWatzmannEndpoints(cluster);
        if (!stubs->watzmann_endpoints.empty()) {
            stubs->watzmann.channel.reset();
            stubs->watzmann.stub.reset();
            stubs->watzmann.last_used = std::chrono::steady_clock::now();
            // Target will be initialized lazily in GetWatzmannStub via CreateWatzmannStub
        }
        clusters_[i] = std::move(stubs);
    }
    
    reporting_thread_ = std::thread(&WatzupProxyImpl::ReportToWatzmann, this);
}

WatzupProxyImpl::~WatzupProxyImpl() {
    stop_reporting_.store(true);
    {
        std::lock_guard<std::mutex> lock(report_mutex_);
        report_cv_.notify_all();
    }
    if (reporting_thread_.joinable()) {
        reporting_thread_.join();
    }
    UnregisterFromWatzmann();
}

Watzmann::StubInterface* WatzupProxyImpl::GetWatzmannStub(int32_t cluster_id) {
    auto it = clusters_.find(cluster_id);
    if (it == clusters_.end()) return nullptr;
    auto& cs = *it->second;
    if (cs.watzmann_endpoints.empty()) return nullptr;
    auto now = std::chrono::steady_clock::now();
    // Respect already injected stub (used in tests)
    if (cs.watzmann.stub) {
        cs.watzmann.last_used = now;
        return cs.watzmann.stub.get();
    }
    bool need_recreate = false;
    if (!cs.watzmann.channel || now - cs.watzmann.last_used > kChannelIdleTimeout) {
        need_recreate = true;
    } else {
        auto state = cs.watzmann.channel->GetState(true);
        if (state == GRPC_CHANNEL_SHUTDOWN || state == GRPC_CHANNEL_TRANSIENT_FAILURE) {
            need_recreate = true;
        }
    }
    if (need_recreate) {
        CreateWatzmannStub(cluster_id);
    }
    cs.watzmann.last_used = now;
    return cs.watzmann.stub.get();
}

void WatzupProxyImpl::CreateWatzmannStub(int32_t cluster_id) {
    auto it = clusters_.find(cluster_id);
    if (it == clusters_.end()) return;
    auto& cs = *it->second;
    if (cs.watzmann_endpoints.empty()) return;

    std::string target;
    if (cs.watzmann_endpoints.size() > 1) {
        target = FormatMultiTarget(cs.watzmann_endpoints);
    } else {
        target = "dns:///" + cs.watzmann_endpoints[0];
    }
    LOG(INFO) << "Watzup (re-)creating Watzmann stub for cluster " << cluster_id << " via target: " << target;
    cs.watzmann_target = target;

    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
    args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
    args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 10000);
    args.SetInt(GRPC_ARG_HTTP2_MIN_SENT_PING_INTERVAL_WITHOUT_DATA_MS, 10000);
    std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
    interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());
    auto channel = grpc::experimental::CreateCustomChannelWithInterceptors(
        cs.watzmann_target, grpc::InsecureChannelCredentials(), args, std::move(interceptors));
    cs.watzmann.channel = channel;
    cs.watzmann.stub = Watzmann::NewStub(channel);
}

Watzlet::StubInterface* WatzupProxyImpl::GetWatzletStub(const std::string& address, ClusterStubs& stubs) {
    std::lock_guard lock(stubs.mutex);
    auto now = std::chrono::steady_clock::now();
    
    // Normalize address to IP to ensure consistent connectivity
    std::string normalized_address = ResolveToIp(address);
    
    auto it = stubs.watzlet_stubs.find(normalized_address);
    if (it != stubs.watzlet_stubs.end()) {
        auto& t = it->second;
        // Respect already injected stub (used in tests)
        if (t.stub) {
            LOG(INFO) << "Watzup: Using existing stub for " << address << " (found via normalized: " << normalized_address << ")";
            t.last_used = now;
            return t.stub.get();
        }
    }
    
    // Check raw address too (in case mock stub was injected with raw name)
    auto it_raw = stubs.watzlet_stubs.find(address);
    if (it_raw != stubs.watzlet_stubs.end()) {
        auto& t = it_raw->second;
        if (t.stub) {
            LOG(INFO) << "Watzup: Using existing stub for " << address << " (found via raw address)";
            t.last_used = now;
            return t.stub.get();
        }
    }

    bool need_recreate = false;
    if (it == stubs.watzlet_stubs.end()) {
        need_recreate = true;
    } else {
        auto& t = it->second;
        if (!t.channel || now - t.last_used > kChannelIdleTimeout ||
            t.channel->GetState(true) == GRPC_CHANNEL_SHUTDOWN) {
            need_recreate = true;
        }
    }
    if (need_recreate) {
        LOG(INFO) << "Watzup: Creating new stub for " << address << " (normalized: " << normalized_address << ")";
        std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
        interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());
        grpc::ChannelArguments args;
        args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
        auto channel = grpc::experimental::CreateCustomChannelWithInterceptors(
            normalized_address, grpc::InsecureChannelCredentials(), args, std::move(interceptors));
        ClusterStubs::TimedWatzletStub t;
        t.channel = channel;
        t.stub = Watzlet::NewStub(channel);
        t.last_used = now;
        stubs.watzlet_stubs[normalized_address] = std::move(t);
    } else {
        it->second.last_used = now;
    }
    return stubs.watzlet_stubs[normalized_address].stub.get();
}

LookupResponse WatzupProxyImpl::LookupKey(const std::string& key, int32_t cluster_id, const std::string& column_family) {
    LookupResponse resp;
    if (clusters_.find(cluster_id) == clusters_.end()) {
        resp.mutable_status()->set_code(Status::NOT_FOUND);
        resp.mutable_status()->set_message(absl::StrFormat("Cluster not found: %d", cluster_id));
        return resp;
    }

    // Determine shard ID to check leader cache
    // We don't know the prefix length or number of shards here easily without asking Watzmann,
    // so for simplicity, we first try to look up the key to get the shard_id.
    // If we want a REAL cache, we need to know how keys map to shards.
    // Let's assume for now that we ask Watzmann once, then cache the leader for THAT shard.

    auto* stub = GetWatzmannStub(cluster_id);
    if (!stub) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message(absl::StrFormat("No Watzmann stub for cluster: %d", cluster_id));
        return resp;
    }

    LookupRequest req;
    req.set_key(key);
    req.set_column_family(column_family);

    // Check if we already have a leader for THIS key? We don't know the shard.
    // Let's do a speculative lookup in the cache if we can guess the shard.
    // Since we don't know shard mapping, we can't easily guess.
    // However, if we've seen this key before and it was in a shard, we might have it.
    // But shard mapping is usually prefix-based.

    // Let's just do the lookup and update the cache.
    // A better implementation would have the Watzup know the shard mapping (from Watzmann).

    // Retry Lookup a few times to survive transient startup/election hiccups
    const int kMaxAttempts = 5;
    int attempt = 0;
    for (; attempt < kMaxAttempts; ++attempt) {
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        resp.Clear();
        auto s = stub->Lookup(&context, req, &resp);
        if (s.ok()) {
            LOG(INFO) << "Watzmann Lookup successful for key " << key << " in column family " << column_family << " (shard " << resp.shard_id() << ", leader " << resp.leader_address() << ")";
            if (resp.status().code() == Status::OK) {
                // Update leader cache
                std::lock_guard<std::mutex> lock(leader_cache_mutex_);
                leader_cache_[{cluster_id, resp.shard_id()}] = resp.leader_address();
            }
            return resp;
        }

        auto code = s.error_code();
        if (code == grpc::StatusCode::UNAVAILABLE ||
            code == grpc::StatusCode::DEADLINE_EXCEEDED ||
            code == grpc::StatusCode::INTERNAL ||
            code == grpc::StatusCode::UNIMPLEMENTED) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50 * (1 << attempt)));
            continue;
        }
        break;
    }

    resp.Clear();
    resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
    resp.mutable_status()->set_message(absl::StrFormat("Watzmann Lookup failed after %d attempts", attempt));
    return resp;
}

void WatzupProxyImpl::PopulateTrace(RequestTrace* trace) {
    if (!trace) return;
    
    std::string current_hostname;
    char hn[256];
    gethostname(hn, sizeof(hn));
    current_hostname = hn;
    
    std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(current_hostname, rpc_port_);
    trace->set_watzup_address(grpc_address);
}

void WatzupProxyImpl::SetCacheSizeMB(int64_t size_mb) {
    size_t size_bytes = static_cast<size_t>(size_mb) * 1024 * 1024;
    if (proxy_cache_) {
        proxy_cache_->update_constraint(size_bytes);
    } else {
        proxy_cache_ = std::make_unique<ProxyCache>(size_bytes);
    }
    
    if (proxy_cache_ && cache_config_.insertion_cardinality() > 0) {
        proxy_cache_->insertion_policy().set_cardinality(cache_config_.insertion_cardinality());
    }
}

void WatzupProxyImpl::SetRegistry(std::shared_ptr<prometheus::Registry> registry) {
    registry_ = registry;
    if (registry_) {
        auto& hit_rate_family = prometheus::BuildGauge()
            .Name("watzup_cache_hit_rate")
            .Help("Cache hit rate")
            .Register(*registry_);
        cache_hit_rate_gauge_ = &hit_rate_family.Add({});

        auto& byte_hit_rate_family = prometheus::BuildGauge()
            .Name("watzup_cache_byte_hit_rate")
            .Help("Cache byte hit rate")
            .Register(*registry_);
        cache_byte_hit_rate_gauge_ = &byte_hit_rate_family.Add({});

        auto& items_family = prometheus::BuildGauge()
            .Name("watzup_cache_items")
            .Help("Number of items in cache")
            .Register(*registry_);
        cache_items_gauge_ = &items_family.Add({});
    }
}

void WatzupProxyImpl::GetSync(const GetRequest* request, GetResponse* response) {
    LOG(INFO) << "Watzup: GetSync called for key: " << request->key() << " in column family: " << request->column_family();
    
    // Check cache
    std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
    if (cache_config_.enabled() && proxy_cache_) {
        auto cached = proxy_cache_->find(cache_key);
        if (cached) {
            LOG(INFO) << "Watzup: GetSync cache hit for key: " << request->key() << " in column family: " << request->column_family();
            response->CopyFrom(*cached);
            PopulateTrace(response->mutable_trace());
            return;
        }
    }

    auto start = std::chrono::steady_clock::now();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        
        LOG(INFO) << "Watzup: GetSync lookup for " << request->key() << " in column family " << request->column_family() << " found " << addresses.size() << " addresses";

        // Try leader first (index 0), then followers as fallback.
        // Shuffling is intentionally avoided to prevent reading stale data from
        // followers that have not yet replicated the latest write.
        bool any_reachable = false;
        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            GetRequest wreq = *request;
            GetResponse wresp;
            auto s = stub->Get(&cctx, wreq, &wresp);
            if (s.ok()) {
                any_reachable = true;
                if (wresp.status().code() == Status::OK) {
                    response->mutable_status()->set_code(Status::OK);
                    *response->mutable_value() = wresp.value();
                    *response->mutable_trace() = wresp.trace();
                    PopulateTrace(response->mutable_trace());
                    LOG(INFO) << "Watzup: GetSync for " << request->key() << " in column family " << request->column_family() << " succeeded from " << addr;
                
                    // Populate cache
                    if (cache_config_.enabled() && proxy_cache_) {
                        proxy_cache_->insert(cache_key, *response);
                    }
                    RecordProxyRpc("GetSync", "OK", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
                    return;
                }
                if (wresp.status().code() == Status::NOT_FOUND) {
                    LOG(INFO) << "Watzup: GetSync for " << request->key() << " from " << addr << " returned NOT_FOUND";
                } else {
                    LOG(INFO) << "Watzup: GetSync for " << request->key() << " from " << addr << " returned status: " << wresp.status().code();
                }
            } else {
                LOG(WARNING) << "Watzup: GetSync for " << request->key() << " to " << addr << " failed with gRPC: " << s.error_code() << ": " << s.error_message();
            }
        }
        if (!any_reachable) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("No reachable Watzlets for key");
            PopulateTrace(response->mutable_trace());
            RecordProxyRpc("GetSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
            return;
        }
    } else {
        LOG(WARNING) << "Watzup: GetSync lookup for " << request->key() << " failed: " << lookup.status().code() << ": " << lookup.status().message();
        response->mutable_status()->CopyFrom(lookup.status());
        PopulateTrace(response->mutable_trace());
        RecordProxyRpc("GetSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
        return;
    }
    response->mutable_status()->set_code(Status::NOT_FOUND);
    PopulateTrace(response->mutable_trace());
    RecordProxyRpc("GetSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
}

void WatzupProxyImpl::PutSync(const PutRequest* request, PutResponse* response) {
    LOG(INFO) << "Watzup: PutSync called for key: " << request->key() << " in column family: " << request->column_family();
    auto start = std::chrono::steady_clock::now();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        PutRequest wreq = *request;
        PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok()) {
            response->mutable_status()->CopyFrom(wresp.status());
            *response->mutable_trace() = wresp.trace();
            PopulateTrace(response->mutable_trace());
            if (wresp.status().code() == Status::OK) {
                LOG(INFO) << "Watzup: PutSync for " << request->key() << " in column family " << request->column_family() << " succeeded at " << lookup.leader_address();
                // Invalidate cache
                if (proxy_cache_) {
                    std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
                    proxy_cache_->remove(cache_key);
                }
                RecordProxyRpc("PutSync", "OK", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
                return;
            }
            LOG(WARNING) << "Watzup: PutSync for " << request->key() << " at " << lookup.leader_address() << " returned status: " << wresp.status().code();
            RecordProxyRpc("PutSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
            return;
        }

        LOG(ERROR) << "Watzup: PutSync for " << request->key() << " to " << lookup.leader_address() << " failed with gRPC: " << s.error_code() << ": " << s.error_message();
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message(absl::StrFormat("Failed to reach Watzlet at %s: %s", lookup.leader_address(), s.error_message()));
        PopulateTrace(response->mutable_trace());
        RecordProxyRpc("PutSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
        return;
    }
    LOG(ERROR) << "Watzup: PutSync lookup failed for " << request->key() << " or no leader found";
    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform PutSync in cluster (lookup failed)");
    PopulateTrace(response->mutable_trace());
    RecordProxyRpc("PutSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
}

void WatzupProxyImpl::DeleteSync(const DeleteRequest* request, DeleteResponse* response) {
    auto start = std::chrono::steady_clock::now();
    LOG(INFO) << "Watzup: DeleteSync called for key: " << request->key() << " in column family: " << request->column_family();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        DeleteRequest wreq = *request;
        DeleteResponse wresp;
        auto s = stub->Delete(&cctx, wreq, &wresp);
        if (s.ok()) {
            response->mutable_status()->CopyFrom(wresp.status());
            *response->mutable_trace() = wresp.trace();
            PopulateTrace(response->mutable_trace());
            if (wresp.status().code() == Status::OK) {
                LOG(INFO) << "Watzup: DeleteSync for " << request->key() << " in column family " << request->column_family() << " succeeded at " << lookup.leader_address();
                // Invalidate cache
                if (proxy_cache_) {
                    std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
                    proxy_cache_->remove(cache_key);
                }
                RecordProxyRpc("DeleteSync", "OK", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
                return;
            }
            LOG(WARNING) << "Watzup: DeleteSync for " << request->key() << " at " << lookup.leader_address() << " returned status: " << wresp.status().code();
            RecordProxyRpc("DeleteSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
            return;
        }

        LOG(ERROR) << "Watzup: DeleteSync for " << request->key() << " to " << lookup.leader_address() << " failed with gRPC: " << s.error_code() << ": " << s.error_message();
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message(absl::StrFormat("Failed to reach Watzlet at %s: %s", lookup.leader_address(), s.error_message()));
        PopulateTrace(response->mutable_trace());
        RecordProxyRpc("DeleteSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
        return;
    }
    LOG(ERROR) << "Watzup: DeleteSync lookup failed for " << request->key() << " or no leader found";
    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform DeleteSync in cluster (lookup failed)");
    PopulateTrace(response->mutable_trace());
    RecordProxyRpc("DeleteSync", "Error", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count(), request, response, request->column_family());
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Get(grpc::CallbackServerContext* context, const GetRequest* request, GetResponse* response) {
    auto* reactor_get = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("WatzupProxy", "Get");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Proxy overloaded (max concurrency reached)");
            reactor_get->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Proxy overloaded"));
            return reactor_get;
        }
    }
    
    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    LOG(INFO) << "Watzup: Get called for key: " << request->key() << " in column family: " << request->column_family();

    auto start = std::chrono::steady_clock::now();
    
    // 1. Try local cluster
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);

        // Shuffle addresses for load balancing
        thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);

        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            // Propagate deadline if present, otherwise default to 2s
            if (context->deadline() != std::chrono::system_clock::time_point::max()) {
                cctx.set_deadline(context->deadline());
            } else {
                cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            }
            GetRequest wreq = *request;
            GetResponse wresp;
            auto s = stub->Get(&cctx, wreq, &wresp);
            if (s.ok() && wresp.status().code() == Status::OK) {
                response->mutable_status()->set_code(Status::OK);
                *response->mutable_value() = wresp.value();
                *response->mutable_trace() = wresp.trace();
                PopulateTrace(response->mutable_trace());

                // Populate cache
                if (proxy_cache_) {
                    std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
                    proxy_cache_->insert(cache_key, *response);
                }

                auto end = std::chrono::steady_clock::now();
                double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
                LOG(INFO) << "Watzup: Get finished for key: " << request->key() << " in column family: " << request->column_family() << " with status: OK";
                
                RecordProxyRpc("Get", "OK", latency_ms, request, response, request->column_family());
                reactor_get->Finish(grpc::Status::OK);
                return reactor_get;
            }
        }
    }

    response->mutable_status()->set_code(Status::NOT_FOUND);
    response->mutable_status()->set_message("Key not found in cluster");
    PopulateTrace(response->mutable_trace());
    auto end = std::chrono::steady_clock::now();
    double latency_ms_err = std::chrono::duration<double, std::milli>(end - start).count();
    RecordProxyRpc("Get", "Error", latency_ms_err, request, response, request->column_family());
    
    reactor_get->Finish(grpc::Status::OK);
    return reactor_get;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Put(grpc::CallbackServerContext* context, const PutRequest* request, PutResponse* response) {
    auto* reactor_put = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("WatzupProxy", "Put");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Proxy overloaded (max concurrency reached)");
            reactor_put->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Proxy overloaded"));
            return reactor_put;
        }
    }

    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    LOG(INFO) << "Watzup: Put called for key: " << request->key() << " in column family: " << request->column_family();
    auto start = std::chrono::steady_clock::now();
    
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    LOG(INFO) << "Watzup: Put: Lookup for key: " << request->key() << " in column family: " << request->column_family() << " in cluster: " << local_cluster_id_ << " returned: " << lookup.DebugString();
    
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        // Propagate deadline if present, otherwise default to 5s
        if (context->deadline() != std::chrono::system_clock::time_point::max()) {
            cctx.set_deadline(context->deadline());
        } else {
            cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        }
        PutRequest wreq = *request;
        PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            *response->mutable_trace() = wresp.trace();
            PopulateTrace(response->mutable_trace());

            // Invalidate cache
            if (proxy_cache_) {
                std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
                proxy_cache_->remove(cache_key);
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: Put finished for key: " << request->key() << " in column family: " << request->column_family() << " with status: OK";
            RecordProxyRpc("Put", "OK", latency_ms, request, response, request->column_family());
            reactor_put->Finish(grpc::Status::OK);
            return reactor_put;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Put in cluster");
    PopulateTrace(response->mutable_trace());
    auto end = std::chrono::steady_clock::now();
    double latency_ms_err = std::chrono::duration<double, std::milli>(end - start).count();
    RecordProxyRpc("Put", "Error", latency_ms_err, request, response, request->column_family());
    
    reactor_put->Finish(grpc::Status::OK);
    return reactor_put;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Delete(grpc::CallbackServerContext* context, const DeleteRequest* request, DeleteResponse* response) {
    LOG(INFO) << "Watzup: Delete called for key: " << request->key() << " in column family: " << request->column_family();
    auto start = std::chrono::steady_clock::now();

    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_, request->column_family());
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        DeleteRequest wreq = *request;
        DeleteResponse wresp;
        auto s = stub->Delete(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            *response->mutable_trace() = wresp.trace();
            PopulateTrace(response->mutable_trace());

            // Invalidate cache
            if (proxy_cache_) {
                std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
                proxy_cache_->remove(cache_key);
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: Delete finished for key: " << request->key() << " in column family: " << request->column_family() << " with status: OK";
            RecordProxyRpc("Delete", "OK", latency_ms, request, response, request->column_family());
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Delete in cluster");
    PopulateTrace(response->mutable_trace());
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Delete finished for key: " << request->key() << " with status: INTERNAL";
    RecordProxyRpc("Delete", "Error", latency_ms, request, response, request->column_family());
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::DeleteRange(grpc::CallbackServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) {
    LOG(INFO) << "Watzup: DeleteRange called for range: [" << request->start_key() << ", " << request->end_key() << ") in column family: " << request->column_family();
    auto start = std::chrono::steady_clock::now();
    
    LookupResponse lookup = LookupKey(request->start_key(), local_cluster_id_, request->column_family());
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
        DeleteRangeRequest wreq = *request;
        DeleteRangeResponse wresp;
        auto s = stub->DeleteRange(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            *response->mutable_trace() = wresp.trace();
            PopulateTrace(response->mutable_trace());
            
            // Invalidate entire cache for simplicity or range invalidation if supported
            if (proxy_cache_) {
                proxy_cache_->clear();
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: DeleteRange finished for range: [" << request->start_key() << ", " << request->end_key() << ") in column family: " << request->column_family() << " with status: OK";
            RecordProxyRpc("DeleteRange", "OK", latency_ms, request, response, request->column_family());
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform DeleteRange in cluster");
    PopulateTrace(response->mutable_trace());
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: DeleteRange finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: INTERNAL";
    RecordProxyRpc("DeleteRange", "Error", latency_ms, request, response, request->column_family());
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerWriteReactor<ScanResponse>* WatzupProxyImpl::Scan(grpc::CallbackServerContext* context, const ScanRequest* request) {
    class ScanReactor : public grpc::ServerWriteReactor<ScanResponse> {
    public:
        ScanReactor(WatzupProxyImpl* service, const ScanRequest* request)
            : service_(service), request_(request) {
            lookup_ = service_->LookupKey(request_->start_key(), service_->local_cluster_id_, request_->column_family());
            if (lookup_.status().code() == Status::OK) {
                if (!lookup_.leader_address().empty()) addresses_.push_back(lookup_.leader_address());
                for (const auto& addr : lookup_.follower_addresses()) addresses_.push_back(addr);

                thread_local std::mt19937 g(std::random_device{}());
                std::shuffle(addresses_.begin(), addresses_.end(), g);
            }
            NextAddress();
        }

        void OnWriteDone(bool ok) override {
            if (ok) {
                ReadNext();
            } else {
                Finish(grpc::Status(grpc::StatusCode::INTERNAL, "Write failed"));
            }
        }

        void OnDone() override { delete this; }

    private:
        void NextAddress() {
            if (addr_idx_ < addresses_.size()) {
                current_address_ = addresses_[addr_idx_++];
                auto stub = service_->GetWatzletStub(current_address_, *service_->clusters_[service_->local_cluster_id_]);
                
                ScanRequest wreq = *request_;
                
                cctx_.reset(new grpc::ClientContext());
                cctx_->set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
                reader_ = stub->Scan(cctx_.get(), wreq);
                ReadNext();
            } else {
                if (!success_) {
                    resp_.Clear();
                    resp_.mutable_status()->set_code(Status::INTERNAL_ERROR);
                    resp_.mutable_status()->set_message("Failed to perform Scan in cluster");
                    service_->PopulateTrace(resp_.mutable_trace());
                    StartWrite(&resp_);
                    error_sent_ = true;
                } else {
                    Finish(grpc::Status::OK);
                }
            }
        }

        void ReadNext() {
            if (error_sent_) {
                Finish(grpc::Status::OK);
                return;
            }
            if (reader_ && reader_->Read(&wresp_)) {
                success_ = true;
                resp_.Clear();
                resp_.mutable_status()->set_code(wresp_.status().code());
                for (const auto& kv : wresp_.kvs()) {
                    auto* new_kv = resp_.add_kvs();
                    new_kv->set_key(kv.key());
                    *new_kv->mutable_value() = kv.value();
                }
                *resp_.mutable_trace() = wresp_.trace();
                service_->PopulateTrace(resp_.mutable_trace());
                StartWrite(&resp_);
            } else {
                reader_.reset();
                if (success_) {
                    Finish(grpc::Status::OK);
                } else {
                    NextAddress();
                }
            }
        }

        WatzupProxyImpl* service_;
        const ScanRequest* request_;
        LookupResponse lookup_;
        std::vector<std::string> addresses_;
        size_t addr_idx_ = 0;
        std::string current_address_;
        std::unique_ptr<grpc::ClientContext> cctx_;
        std::unique_ptr<grpc::ClientReaderInterface<watzdb::ScanResponse>> reader_;
        ScanResponse wresp_;
        ScanResponse resp_;
        bool success_ = false;
        bool error_sent_ = false;
    };

    return new ScanReactor(this, request);
}

bool WatzupProxyImpl::DebugScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                          std::vector<std::pair<std::string, std::string>>& out_kvs,
                          std::string* status_text) {
    std::vector<std::pair<std::string, Value>> kvs;
    if (ScanCollect(start_key, end_key, limit, kvs, status_text)) {
        for (const auto& kv : kvs) {
            std::string text_val;
            google::protobuf::TextFormat::PrintToString(kv.second, &text_val);
            out_kvs.emplace_back(kv.first, text_val);
        }
        return true;
    }
    return false;
}

bool WatzupProxyImpl::ScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                          std::vector<std::pair<std::string, Value>>& out_kvs,
                          std::string* status_text, const std::string& column_family) {
    if (status_text) *status_text = "Error";
    LookupResponse lookup = LookupKey(start_key, local_cluster_id_, column_family);
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);
        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            ScanRequest wreq;
            wreq.set_start_key(start_key);
            wreq.set_end_key(end_key);
            wreq.set_limit(limit);
            wreq.set_column_family(column_family);
            auto reader = stub->Scan(&cctx, wreq);
            ScanResponse wresp;
            bool any = false;
            while (reader->Read(&wresp)) {
                any = true;
                for (const auto& kv : wresp.kvs()) {
                    out_kvs.emplace_back(kv.key(), kv.value());
                    if ((int)out_kvs.size() >= limit && limit > 0) break;
                }
                if ((int)out_kvs.size() >= limit && limit > 0) break;
            }
            auto s = reader->Finish();
            if (s.ok()) {
                if (status_text) *status_text = any ? "OK" : "OK (no results)";
                return true;
            }
        }
    }
    if (status_text) *status_text = "Failed to perform Scan in cluster";
    return false;
}

bool WatzupProxyImpl::ScanCollectFull(const ScanRequest& req, int32_t limit,
                                      std::vector<std::pair<std::string, Value>>& out_kvs,
                                      std::string* status_text) {
    if (status_text) *status_text = "Error";
    LookupResponse lookup = LookupKey(req.start_key(), local_cluster_id_, req.column_family());
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);
        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            ScanRequest wreq = req;
            wreq.set_limit(limit);
            auto reader = stub->Scan(&cctx, wreq);
            ScanResponse wresp;
            bool any = false;
            while (reader->Read(&wresp)) {
                any = true;
                for (const auto& kv : wresp.kvs()) {
                    out_kvs.emplace_back(kv.key(), kv.value());
                    if ((int)out_kvs.size() >= limit && limit > 0) break;
                }
                if ((int)out_kvs.size() >= limit && limit > 0) break;
            }
            auto s = reader->Finish();
            if (s.ok()) {
                if (status_text) *status_text = any ? "OK" : "OK (no results)";
                return true;
            }
        }
    }
    if (status_text) *status_text = "Failed to perform Scan in cluster";
    return false;
}

bool WatzupProxyImpl::ScanCollectAllShards(const ScanRequest& req, int32_t limit,
                                           std::vector<std::pair<std::string, Value>>& out_kvs,
                                           std::vector<std::string>* contributing_tasks,
                                           std::string* status_text) {
    if (status_text) *status_text = "Error";
    auto* wm = GetWatzmannStub(local_cluster_id_);
    if (!wm) {
        if (status_text) *status_text = "No watzmann stub available";
        return false;
    }
    ListWatzletsRequest lreq;
    lreq.set_cluster_id(local_cluster_id_);
    ListWatzletsResponse lresp;
    grpc::ClientContext lctx;
    auto ls = wm->ListWatzlets(&lctx, lreq, &lresp);
    if (!ls.ok() || lresp.status().code() != Status::OK) {
        if (status_text) *status_text = "ListWatzlets failed: " + ls.error_message();
        return false;
    }
    // Collect one leader per shard (fallback to any watzlet if no leader found)
    std::map<int32_t, std::string> shard_leaders;
    for (const auto& t : lresp.watzlets()) {
        if (t.is_leader()) shard_leaders[t.shard_id()] = t.grpc_address();
    }
    for (const auto& t : lresp.watzlets()) {
        if (shard_leaders.find(t.shard_id()) == shard_leaders.end())
            shard_leaders[t.shard_id()] = t.grpc_address();
    }
    bool all_ok = true;
    for (const auto& [shard_id, addr] : shard_leaders) {
        LOG(INFO) << "ScanCollectAllShards: scanning shard " << shard_id << " at " << addr << " cf=" << req.column_family();
        auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        ScanRequest wreq = req;
        wreq.set_limit(limit);
        auto reader = stub->Scan(&cctx, wreq);
        ScanResponse wresp;
        bool contributed = false;
        while (reader->Read(&wresp)) {
            for (const auto& kv : wresp.kvs()) {
                out_kvs.emplace_back(kv.key(), kv.value());
                contributed = true;
                if (limit > 0 && (int)out_kvs.size() >= limit) break;
            }
            if (limit > 0 && (int)out_kvs.size() >= limit) break;
        }
        auto s = reader->Finish();
        if (!s.ok()) {
            LOG(WARNING) << "ScanCollectAllShards: shard " << shard_id << " at " << addr << " failed (code=" << s.error_code() << "): " << s.error_message();
            all_ok = false;
        } else if (contributed && contributing_tasks) {
            contributing_tasks->push_back(addr);
        }
        if (limit > 0 && (int)out_kvs.size() >= limit) break;
    }
    if (status_text) *status_text = all_ok ? "OK" : "Partial results (some shards failed)";
    return all_ok;
}

grpc::ServerReadReactor<WriteBatchRequest>* WatzupProxyImpl::WriteBatch(grpc::CallbackServerContext* context, WriteBatchResponse* response) {
    class WriteBatchReactor : public grpc::ServerReadReactor<WriteBatchRequest> {
    public:
        WriteBatchReactor(WatzupProxyImpl* service, WriteBatchResponse* response)
            : service_(service), response_(response) {
            start_ = std::chrono::steady_clock::now();
            StartRead(&request_);
        }

        void OnReadDone(bool ok) override {
            if (ok) {
                if (first_) {
                    first_ = false;
                    aggregated_req_.set_column_family(request_.column_family());
                } else if (aggregated_req_.column_family() != request_.column_family()) {
                    FailAndFinish("WriteBatch must be for the same column family");
                    return;
                }
                
                for (const auto& p : request_.puts()) {
                    puts_.push_back(p);
                }
                for (const auto& d : request_.deletes()) {
                    deletes_.push_back(d);
                }
                
                StartRead(&request_);
            } else {
                Process();
            }
        }

        void OnDone() override { delete this; }

    private:
        void Process() {
            // If nothing to do, succeed fast
            if (puts_.empty() && deletes_.empty()) {
                response_->mutable_status()->set_code(Status::OK);
                RecordAndFinish("OK");
                return;
            }

            // 1) Lookup shard leaders for all keys in one batch via Watzmann
            auto* wm = service_->GetWatzmannStub(service_->local_cluster_id_);
            if (!wm) {
                FailAndFinish("No Watzmann stub for cluster");
                return;
            }
            LookupBatchRequest lreq;
            lreq.set_column_family(aggregated_req_.column_family());
            for (const auto& p : puts_) lreq.add_keys(p.key());
            for (const auto& d : deletes_) lreq.add_keys(d);
            LookupBatchResponse lres;
            {
                grpc::ClientContext cctx;
                cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
                auto s = wm->LookupBatch(&cctx, lreq, &lres);
                if (!s.ok() || lres.status().code() != Status::OK) {
                    FailAndFinish("Watzmann LookupBatch failed");
                    return;
                }
            }

            // Build map: shard_id -> leader_address
            std::map<int32_t, std::string> shard_leader;
            for (const auto& si : lres.shard_infos()) {
                shard_leader[si.shard_id()] = si.leader_address();
            }

            // 2) Group operations per leader address
            struct Group {
                WriteBatchRequest req;
            };
            std::map<std::string, Group> groups; // leader_address -> group

            // Puts occupy first N indices in key_shard_ids
            int base = 0;
            for (size_t i = 0; i < puts_.size(); ++i) {
                if (i >= (size_t)lres.key_shard_ids_size()) { FailAndFinish("LookupBatch response too small (puts)"); return; }
                int32_t shard_id = lres.key_shard_ids((int)i);
                auto it = shard_leader.find(shard_id);
                if (it == shard_leader.end() || it->second.empty()) { FailAndFinish("Missing leader for shard (put)"); return; }
                auto& g = groups[it->second];
                g.req.set_column_family(aggregated_req_.column_family());
                auto* np = g.req.add_puts();
                np->set_key(puts_[i].key());
                *np->mutable_value() = puts_[i].value();
            }
            base = (int)puts_.size();
            for (size_t j = 0; j < deletes_.size(); ++j) {
                int idx = base + (int)j;
                if (idx >= lres.key_shard_ids_size()) { FailAndFinish("LookupBatch response too small (deletes)"); return; }
                int32_t shard_id = lres.key_shard_ids(idx);
                auto it = shard_leader.find(shard_id);
                if (it == shard_leader.end() || it->second.empty()) { FailAndFinish("Missing leader for shard (delete)"); return; }
                auto& g = groups[it->second];
                g.req.set_column_family(aggregated_req_.column_family());
                g.req.add_deletes(deletes_[j]);
            }

            // 3) Send one WriteBatch per leader
            for (auto& [leader_addr, grp] : groups) {
                LOG(INFO) << "Watzup: Sending WriteBatch to leader " << leader_addr << " with " << grp.req.puts_size() << " puts and " << grp.req.deletes_size() << " deletes";
                auto* wl = service_->GetWatzletStub(leader_addr, *service_->clusters_[service_->local_cluster_id_]);
                grpc::ClientContext cctx;
                WriteBatchResponse wresp;
                auto writer = wl->WriteBatch(&cctx, &wresp);
                if (!writer->Write(grp.req)) {
                    FailAndFinish(absl::StrFormat("Watzlet WriteBatch write failed for leader %s", leader_addr));
                    return;
                }
                writer->WritesDone();
                auto s = writer->Finish();
                if (!s.ok()) {
                    FailAndFinish(absl::StrFormat("Watzlet WriteBatch RPC failed for leader %s: %s", leader_addr, s.error_message()));
                    return;
                }
                if (wresp.status().code() != Status::OK) {
                    FailAndFinish(absl::StrFormat("Watzlet WriteBatch returned error for leader %s: %d (%s)", leader_addr, wresp.status().code(), wresp.status().message()));
                    return;
                }
                LOG(INFO) << "Watzup: WriteBatch to leader " << leader_addr << " succeeded";
            }

            response_->mutable_status()->set_code(Status::OK);
            
            // Invalidate cache for all keys in the batch
            if (service_->proxy_cache_) {
                for (const auto& put : puts_) {
                    std::string cache_key = aggregated_req_.column_family().empty() ? put.key() : aggregated_req_.column_family() + ":" + put.key();
                    service_->proxy_cache_->remove(cache_key);
                }
                for (const auto& del : deletes_) {
                    std::string cache_key = aggregated_req_.column_family().empty() ? del : aggregated_req_.column_family() + ":" + del;
                    service_->proxy_cache_->remove(cache_key);
                }
            }

            RecordAndFinish("OK");
        }

        void FailAndFinish(const std::string& err) {
            response_->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response_->mutable_status()->set_message(err);
            RecordAndFinish("Error");
        }

        void RecordAndFinish(const std::string& status) {
            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start_).count();
            service_->PopulateTrace(response_->mutable_trace());
            RecordProxyRpc("WriteBatch", status, latency_ms, &aggregated_req_, response_, aggregated_req_.column_family());
            Finish(grpc::Status::OK);
        }

        WatzupProxyImpl* service_;
        WriteBatchResponse* response_;
        WriteBatchRequest request_;
        bool first_ = true;
        std::vector<KeyValue> puts_;
        std::vector<std::string> deletes_;
        std::chrono::steady_clock::time_point start_;
        WriteBatchRequest aggregated_req_;
    };

    return new WriteBatchReactor(this, response);
}


grpc::ServerUnaryReactor* WatzupProxyImpl::SqlQuery(grpc::CallbackServerContext* context, const SqlQueryRequest* request, SqlQueryResponse* response) {
    auto* reactor = context->DefaultReactor();
    *response = SqlQuerySync(request->sql());
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

SqlQueryResponse WatzupProxyImpl::SqlQuerySync(const std::string& sql) {
    std::lock_guard<std::mutex> lk(sql_engine_mutex_);
    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::string> contributing_tasks;
    SqlQueryResponse resp = sql_engine_->Execute(sql, &contributing_tasks);
    auto t1 = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    resp.set_query_latency_ms(latency_ms);
    for (const auto& addr : contributing_tasks)
        resp.add_contributing_tasks(addr);
    return resp;
}

const sql::SqlStats& WatzupProxyImpl::GetSqlStats() const {
    return sql_engine_->Stats();
}

void WatzupProxyImpl::SetRaftNode(WatzupRaftNode* raft_node) {
    raft_node_ = raft_node;
    if (sql_engine_ && raft_node_) {
        // Install the Raft-backed distributed lock manager so that sequence
        // reads and table INSERTs are serialized across all watzup instances.
        sql_engine_->SetLockManager(raft_node_);
    }
}

void WatzupProxyImpl::TriggerReport() {
    {
        std::lock_guard lock(report_mutex_);
        report_immediately_.store(true);
    }
    report_cv_.notify_all();
}

void WatzupProxyImpl::UnregisterFromWatzmann() {
    auto* stub = GetWatzmannStub(local_cluster_id_);
    if (!stub) return;

    std::string host_for_advertise;
    auto cl_st = ConfigUtils::GetClusterConfig(config_, local_cluster_id_);
    if (cl_st.ok() && watzup_id_ >= 0 && watzup_id_ < cl_st->watzup_size()) {
        const auto& wc = cl_st->watzup(watzup_id_);
        if (!wc.hostname().empty()) {
            host_for_advertise = wc.hostname();
        }
    }
    if (host_for_advertise.empty()) {
        char hn[256];
        gethostname(hn, sizeof(hn));
        host_for_advertise = hn;
    }
    std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(host_for_advertise, rpc_port_);

    UnregisterWatzupRequest req;
    req.set_watzup_id(watzup_id_);
    req.set_grpc_address(grpc_address);
    req.set_task_uuid(task_uuid_);

    UnregisterWatzupResponse resp;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
    auto status = stub->UnregisterWatzup(&context, req, &resp);
    if (status.ok() && resp.status().code() == Status::OK) {
        LOG(INFO) << "Watzup " << watzup_id_ << " successfully unregistered";
    } else {
        LOG(WARNING) << "Watzup " << watzup_id_ << " failed to unregister: "
                     << (status.ok() ? resp.status().message() : status.error_message());
    }
}

std::string WatzupProxyImpl::HostForAdvertise() {
    auto cl_st = ConfigUtils::GetClusterConfig(config_, local_cluster_id_);
    if (cl_st.ok() && watzup_id_ >= 0 && watzup_id_ < cl_st->watzup_size()) {
        const auto& wc = cl_st->watzup(watzup_id_);
        if (!wc.hostname().empty()) {
            return wc.hostname();
        }
    }
    char hn[256];
    gethostname(hn, sizeof(hn));
    return hn;
}

void WatzupProxyImpl::ReportToWatzmann() {
    int retry_delay_ms = 100;
    const int max_retry_delay_ms = 5000;

    auto it = clusters_.find(local_cluster_id_);
    if (it == clusters_.end()) {
        LOG(ERROR) << "Watzup " << watzup_id_ << " tried to report to Watzmann, but no cluster config found for cluster " << local_cluster_id_;
        return;
    }

    RegisterWatzupRequest req;
    req.set_watzup_id(watzup_id_);
    req.set_task_uuid(task_uuid_);
    req.set_build_version(kBuildVersion);

    while (!stop_reporting_.load()) {
        // As we're running on Kubernetes, repeat the host lookup on every iteration.
        std::string host_for_advertise = HostForAdvertise();

        std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(host_for_advertise, rpc_port_);
        std::string web_address = ConfigUtils::GetPublicWebAddress(host_for_advertise, web_port_);

        req.set_grpc_address(grpc_address);
        req.set_web_address(web_address);

        bool success = false;
        auto* stub = GetWatzmannStub(local_cluster_id_);
        if (stub) {
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            RegisterWatzupResponse resp;
            auto s = stub->RegisterWatzup(&context, req, &resp);
            Metrics::Get().RecordRpc("Watzmann", "RegisterWatzup", success ? "OK" : "Error", 0.0, false);

            success = s.ok() && resp.status().code() == Status::OK;
            if (success) {
                VLOG(1) << "Registered Watzup with Watzmann: " << grpc_address;
                retry_delay_ms = 100;

                // Log cache statistics if interval passed
                if (proxy_cache_ && cache_config_.stats_log_interval_min() > 0) {
                    auto now = std::chrono::steady_clock::now();
                    if (now - last_cache_stats_log_ >= std::chrono::minutes(cache_config_.stats_log_interval_min())) {
                        LOG(INFO) << "Watzup Cache Stats: "
                                  << "Hit Rate: " << proxy_cache_->hit_rate() * 100.0 << "%, "
                                  << "Byte Hit Rate: " << proxy_cache_->byte_hit_rate() * 100.0 << "%, "
                                  << "Items: " << proxy_cache_->number_of_items() << ", "
                                  << "Bytes: " << proxy_cache_->constraint_policy().memory();
                        last_cache_stats_log_ = now;
                    }
                }

                // Update Prometheus metrics
                if (proxy_cache_ && registry_) {
                    if (cache_hit_rate_gauge_) cache_hit_rate_gauge_->Set(proxy_cache_->hit_rate());
                    if (cache_byte_hit_rate_gauge_) cache_byte_hit_rate_gauge_->Set(proxy_cache_->byte_hit_rate());
                    if (cache_items_gauge_) cache_items_gauge_->Set(static_cast<double>(proxy_cache_->number_of_items()));
                }
            } else {
                if ((s.ok() && resp.status().code() == Status::NOT_LEADER) ||
                    s.error_code() == grpc::StatusCode::FAILED_PRECONDITION ||
                    s.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
                    VLOG(1) << "Watzmann instance was not ready or not leader for Watzup registration, will retry.";

                    if (s.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
                        CreateWatzmannStub(local_cluster_id_);
                    }

                    // If server provided a leader hint, redirect our stub to that endpoint immediately.
                    if (!resp.leader_hint().empty()) {
                        std::lock_guard lk(clusters_[local_cluster_id_]->mutex);
                        auto& cs = *clusters_[local_cluster_id_];
                        const std::string& target = resp.leader_hint();
                        if (cs.watzmann_target == target) {
                            // Already targeting the hint, don't recreate unnecessarily
                            return;
                        }
                        LOG(INFO) << "Watzup: Redirecting Watzmann target to leader hint: " << target;
                        grpc::ChannelArguments args;
                        args.SetLoadBalancingPolicyName("pick_first");
                        args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
                        args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
                        args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
                        args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
                        args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 5000);
                        std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>>
                            interceptors2;
                        interceptors2.push_back(std::make_unique<ClientTracingInterceptorFactory>());
                        auto channel = grpc::experimental::CreateCustomChannelWithInterceptors(
                            target, grpc::InsecureChannelCredentials(), args, std::move(interceptors2));
                        cs.watzmann.channel = channel;
                        cs.watzmann.stub = Watzmann::NewStub(channel);
                        cs.watzmann_target = target;
                    }
                } else {
                    std::string error_msg = s.ok() ? resp.status().message() : s.error_message();
                    LOG(ERROR) << "Failed to register Watzup with Watzmann: " << error_msg
                                   << " | gRPC Status: " << s.error_code() << ": " << s.error_message()
                                   << " | Response Status: " << resp.status().code() << ": " << resp.status().message()
                                   << " | Request: { watzup_id: " << req.watzup_id()
                                   << ", address: \"" << req.grpc_address() << "\" }";
                }
            }
        } else {
            // No Watzmann endpoint configured for this cluster; keep success=false and retry later.
            LOG(WARNING) << "No Watzmann stub available for cluster " << local_cluster_id_
                         << ", skipping registration attempt.";
        }


        {
            std::unique_lock lock(report_mutex_);
            auto wait_duration = success ? std::chrono::seconds(heartbeat_interval_sec_)
                                           : std::chrono::milliseconds(retry_delay_ms);
            report_cv_.wait_for(lock, wait_duration, [this] {
                return stop_reporting_.load() || report_immediately_.load();
            });
            report_immediately_.store(false);
        }

        if (stop_reporting_.load()) break;

        if (!success) {
            retry_delay_ms = std::min(max_retry_delay_ms, retry_delay_ms * 2);
        }
    }
}

void WatzupProxyImpl::SetWatzmannStub(int32_t cluster_id, std::unique_ptr<Watzmann::StubInterface> stub) {
    if (clusters_.count(cluster_id)) {
        std::lock_guard<std::mutex> lock(clusters_[cluster_id]->mutex);
        clusters_[cluster_id]->watzmann.stub = std::move(stub);
        clusters_[cluster_id]->watzmann.channel.reset();
        clusters_[cluster_id]->watzmann.last_used = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzup: Injected Watzmann stub for cluster " << cluster_id;
    }
}

void WatzupProxyImpl::SetWatzletStub(int32_t cluster_id, const std::string& address, std::unique_ptr<Watzlet::StubInterface> stub) {
    if (clusters_.count(cluster_id)) {
        std::lock_guard<std::mutex> lock(clusters_[cluster_id]->mutex);
        ClusterStubs::TimedWatzletStub t;
        t.stub = std::move(stub);
        t.channel.reset();
        t.last_used = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzup: Injecting mock stub for cluster " << cluster_id << " at " << address;
        clusters_[cluster_id]->watzlet_stubs[address] = std::move(t);
    }
}

bool WatzupProxyImpl::IsConnected() const {
    if (stop_reporting_) return false;
    // We are connected if we have a Watzmann stub for our local cluster
    auto it = clusters_.find(local_cluster_id_);
    if (it == clusters_.end()) return false;
    std::lock_guard<std::mutex> lock(it->second->mutex);
    return it->second->watzmann.stub != nullptr;
}

} // namespace watzdb
