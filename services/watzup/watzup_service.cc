#include "watzup_service.h"
#include "absl/log/log.h"
#include "services/common/monitoring/metrics.h"
#include <google/protobuf/text_format.h>
#include "absl/strings/str_format.h"
#include <algorithm>
#include <random>
#include <chrono>
#include <unistd.h>
#include <thread>
#include "services/common/net_util.h"
#include "services/common/config/config_utils.h"
#include "services/common/interceptor/interceptor.h"

namespace watzdb {

static void RecordProxyRpc(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res) {
    std::string req_text, res_text;
    google::protobuf::TextFormat::Printer printer;
    printer.SetSingleLineMode(true);
    if (req) printer.PrintToString(*req, &req_text);
    if (res) printer.PrintToString(*res, &res_text);
    Metrics::Get().RecordRpc("WatzupProxy", method, status, latency_ms, req_text, res_text, true);
}

WatzupProxyImpl::WatzupProxyImpl(int32_t local_cluster_id, const GlobalConfig& config)
    : local_cluster_id_(local_cluster_id), config_(config) {
    
    // Initialize clusters with target endpoints; channels are created lazily
    for (int i = 0; i < config_.clusters_size(); ++i) {
        auto stubs = std::make_unique<ClusterStubs>();
        const auto& cluster = config_.clusters(i);
        std::vector<std::string> endpoints = ConfigUtils::GetWatzmannEndpoints(cluster);
        std::string target;
        if (endpoints.size() > 1) {
            target = FormatMultiTarget(endpoints);
        } else if (endpoints.size() == 1) {
            target = ResolveToIp(endpoints[0]);
        }
        if (!target.empty()) {
            if (target.find(':') != std::string::npos && target.find("ipv4:") == std::string::npos) {
                target = "ipv4:" + target;
            }
            LOG(INFO) << "Watzup prepared Watzmann target for cluster " << i << ": " << target;
            stubs->watzmann.channel.reset();
            stubs->watzmann.stub.reset();
            stubs->watzmann.last_used = std::chrono::steady_clock::now();
            stubs->watzmann_target = target;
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
}

Watzmann::StubInterface* WatzupProxyImpl::GetWatzmannStub(int32_t cluster_id) {
    auto it = clusters_.find(cluster_id);
    if (it == clusters_.end()) return nullptr;
    auto& cs = *it->second;
    if (cs.watzmann_target.empty()) return nullptr;
    auto now = std::chrono::steady_clock::now();
    // Respect already injected stub (used in tests)
    if (cs.watzmann.stub) {
        cs.watzmann.last_used = now;
        return cs.watzmann.stub.get();
    }
    bool need_recreate = false;
    if (!cs.watzmann.channel || now - cs.watzmann.last_used > kChannelIdleTimeout ||
        cs.watzmann.channel->GetState(true) == GRPC_CHANNEL_SHUTDOWN) {
        need_recreate = true;
    }
    if (need_recreate) {
        grpc::ChannelArguments args;
        args.SetLoadBalancingPolicyName("round_robin");
        args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
        std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
        interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());
        auto channel = grpc::experimental::CreateCustomChannelWithInterceptors(
            cs.watzmann_target, grpc::InsecureChannelCredentials(), args, std::move(interceptors));
        cs.watzmann.channel = channel;
        cs.watzmann.stub = Watzmann::NewStub(channel);
    }
    cs.watzmann.last_used = now;
    return cs.watzmann.stub.get();
}

Watzlet::StubInterface* WatzupProxyImpl::GetWatzletStub(const std::string& address, ClusterStubs& stubs) {
    std::lock_guard<std::mutex> lock(stubs.mutex);
    auto now = std::chrono::steady_clock::now();
    
    // Normalize address to IP to ensure consistent connectivity
    std::string normalized_address = ResolveToIp(address);
    
    auto it = stubs.watzlet_stubs.find(normalized_address);
    bool need_recreate = false;
    if (it == stubs.watzlet_stubs.end()) {
        need_recreate = true;
    } else {
        auto& t = it->second;
        // Respect already injected stub (used in tests)
        if (t.stub) {
            t.last_used = now;
            return t.stub.get();
        }
        if (!t.channel || now - t.last_used > kChannelIdleTimeout ||
            t.channel->GetState(true) == GRPC_CHANNEL_SHUTDOWN) {
            need_recreate = true;
        }
    }
    if (need_recreate) {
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

LookupResponse WatzupProxyImpl::LookupKey(const std::string& key, int32_t cluster_id) {
    LookupResponse resp;
    if (clusters_.find(cluster_id) == clusters_.end()) {
        resp.mutable_status()->set_code(Status::NOT_FOUND);
        resp.mutable_status()->set_message(absl::StrFormat("Cluster not found: %d", cluster_id));
        return resp;
    }

    auto* stub = GetWatzmannStub(cluster_id);
    if (!stub) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message(absl::StrFormat("No Watzmann stub for cluster: %d", cluster_id));
        return resp;
    }

    LookupRequest req;
    req.set_key(key);

    // Retry Lookup a few times to survive transient startup/election hiccups
    const int kMaxAttempts = 5;
    int attempt = 0;
    for (; attempt < kMaxAttempts; ++attempt) {
        grpc::ClientContext context;
        // Slightly longer deadline than before to account for round_robin picking an unready subchannel
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        resp.Clear();
        auto s = stub->Lookup(&context, req, &resp);
        if (s.ok()) {
            return resp; // Embedded Status will indicate OK/NOT_FOUND, etc.
        }

        // Retry on transient transport errors
        auto code = s.error_code();
        if (code == grpc::StatusCode::UNAVAILABLE ||
            code == grpc::StatusCode::DEADLINE_EXCEEDED ||
            code == grpc::StatusCode::INTERNAL ||
            code == grpc::StatusCode::UNIMPLEMENTED) {
            VLOG(1) << "Lookup attempt " << (attempt + 1) << " failed with gRPC " << code
                    << ": '" << s.error_message() << "', retrying...";
            // Exponential backoff: 50ms, 100ms, 200ms, 400ms
            std::this_thread::sleep_for(std::chrono::milliseconds(50 * (1 << attempt)));
            continue;
        }

        // Non-retryable transport error
        break;
    }

    // Give a meaningful synthetic status back to caller
    resp.Clear();
    resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
    resp.mutable_status()->set_message(absl::StrFormat("Watzmann Lookup failed after %d attempts", attempt));
    return resp;
}

void WatzupProxyImpl::GetSync(const WatzupGetRequest* request, WatzupGetResponse* response) {
    LOG(INFO) << "Watzup: GetSync called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        static thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);
        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            watzdb::GetRequest wreq;
            wreq.set_key(request->key());
            watzdb::GetResponse wresp;
            auto s = stub->Get(&cctx, wreq, &wresp);
            if (s.ok() && wresp.status().code() == Status::OK) {
                response->mutable_status()->set_code(Status::OK);
                *response->mutable_value() = wresp.value();
                response->set_cluster_id(local_cluster_id_);
                response->set_watzlet_address(addr);
                response->set_forwarded(false);
                return;
            }
        }
    }
    response->mutable_status()->set_code(Status::NOT_FOUND);
}

void WatzupProxyImpl::PutSync(const WatzupPutRequest* request, WatzupPutResponse* response) {
    LOG(INFO) << "Watzup: PutSync called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::PutRequest wreq;
        wreq.set_key(request->key());
        *wreq.mutable_value() = request->value();
        watzdb::PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            response->set_cluster_id(local_cluster_id_);
            response->set_watzlet_address(lookup.leader_address());
            response->set_forwarded(false);
            return;
        }
    }
    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform PutSync in cluster");
}

void WatzupProxyImpl::DeleteSync(const WatzupDeleteRequest* request, WatzupDeleteResponse* response) {
    LOG(INFO) << "Watzup: DeleteSync called for key: " << request->key();
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::DeleteRequest wreq;
        wreq.set_key(request->key());
        watzdb::DeleteResponse wresp;
        auto s = stub->Delete(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            response->set_cluster_id(local_cluster_id_);
            response->set_watzlet_address(lookup.leader_address());
            response->set_forwarded(false);
            return;
        }
    }
    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform DeleteSync in cluster");
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Get(grpc::CallbackServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) {
    LOG(INFO) << "Watzup: Get called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    
    // 1. Try local cluster
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);

        // Shuffle addresses for load balancing
        static thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);

        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            watzdb::GetRequest wreq;
            wreq.set_key(request->key());
            watzdb::GetResponse wresp;
            auto s = stub->Get(&cctx, wreq, &wresp);
            if (s.ok() && wresp.status().code() == Status::OK) {
                response->mutable_status()->set_code(Status::OK);
                *response->mutable_value() = wresp.value();
                response->set_cluster_id(local_cluster_id_);
                response->set_watzlet_address(addr);
                response->set_forwarded(false);

                {
                    std::lock_guard<std::mutex> lock(debug_mutex_);
                    last_debug_info_ = {local_cluster_id_, addr, false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
                }

                auto end = std::chrono::steady_clock::now();
                double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
                LOG(INFO) << "Watzup: Get finished for key: " << request->key() << " with status: OK";
                
                // Pretty-print response for metrics/logging if it's a Value
                std::string res_debug;
                google::protobuf::TextFormat::PrintToString(*response, &res_debug);
                RecordProxyRpc("Get", "OK", latency_ms, request, response);
                auto* reactor = context->DefaultReactor();
                reactor->Finish(grpc::Status::OK);
                return reactor;
            }
        }
    }

    response->mutable_status()->set_code(Status::NOT_FOUND);
    response->mutable_status()->set_message("Key not found in cluster");
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Get finished for key: " << request->key() << " with status: OK (NOT_FOUND)";
    RecordProxyRpc("Get", "Error", latency_ms, request, response);
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Put(grpc::CallbackServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) {
    LOG(INFO) << "Watzup: Put called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    LOG(INFO) << "Watzup: Put: Lookup for key: " << request->key() << " in cluster: " << local_cluster_id_ << " returned: " << lookup.DebugString();
    
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::PutRequest wreq;
        wreq.set_key(request->key());
        *wreq.mutable_value() = request->value();
        watzdb::PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            response->set_cluster_id(local_cluster_id_);
            response->set_watzlet_address(lookup.leader_address());
            response->set_forwarded(false);

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {local_cluster_id_, lookup.leader_address(), false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: Put finished for key: " << request->key() << " with status: OK";
            RecordProxyRpc("Put", "OK", latency_ms, request, response);
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Put in cluster");
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Put finished for key: " << request->key() << " with status: INTERNAL";
    RecordProxyRpc("Put", "Error", latency_ms, request, response);
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::Delete(grpc::CallbackServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) {
    LOG(INFO) << "Watzup: Delete called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();

    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::DeleteRequest wreq;
        wreq.set_key(request->key());
        watzdb::DeleteResponse wresp;
        auto s = stub->Delete(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            response->set_cluster_id(local_cluster_id_);
            response->set_watzlet_address(lookup.leader_address());
            response->set_forwarded(false);

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {local_cluster_id_, lookup.leader_address(), false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: Delete finished for key: " << request->key() << " with status: OK";
            RecordProxyRpc("Delete", "OK", latency_ms, request, response);
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Delete in cluster");
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Delete finished for key: " << request->key() << " with status: INTERNAL";
    RecordProxyRpc("Delete", "Error", latency_ms, request, response);
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerUnaryReactor* WatzupProxyImpl::DeleteRange(grpc::CallbackServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) {
    LOG(INFO) << "Watzup: DeleteRange called for range: [" << request->start_key() << ", " << request->end_key() << ")";
    auto start = std::chrono::steady_clock::now();
    
    LookupResponse lookup = LookupKey(request->start_key(), local_cluster_id_);
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
        watzdb::DeleteRangeRequest wreq;
        wreq.set_start_key(request->start_key());
        wreq.set_end_key(request->end_key());
        watzdb::DeleteRangeResponse wresp;
        auto s = stub->DeleteRange(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            
            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
            LOG(INFO) << "Watzup: DeleteRange finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: OK";
            RecordProxyRpc("DeleteRange", "OK", latency_ms, request, response);
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform DeleteRange in cluster");
    
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: DeleteRange finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: INTERNAL";
    RecordProxyRpc("DeleteRange", "Error", latency_ms, request, response);
    
    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

grpc::ServerWriteReactor<WatzupScanResponse>* WatzupProxyImpl::Scan(grpc::CallbackServerContext* context, const WatzupScanRequest* request) {
    class ScanReactor : public grpc::ServerWriteReactor<WatzupScanResponse> {
    public:
        ScanReactor(WatzupProxyImpl* service, const WatzupScanRequest* request)
            : service_(service), request_(request) {
            lookup_ = service_->LookupKey(request_->start_key(), service_->local_cluster_id_);
            if (lookup_.status().code() == Status::OK) {
                if (!lookup_.leader_address().empty()) addresses_.push_back(lookup_.leader_address());
                for (const auto& addr : lookup_.follower_addresses()) addresses_.push_back(addr);
                
                static thread_local std::mt19937 g(std::random_device{}());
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
                
                watzdb::ScanRequest wreq;
                wreq.set_start_key(request_->start_key());
                wreq.set_end_key(request_->end_key());
                wreq.set_limit(request_->limit());
                
                cctx_.reset(new grpc::ClientContext());
                cctx_->set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
                reader_ = stub->Scan(cctx_.get(), wreq);
                ReadNext();
            } else {
                if (!success_) {
                    resp_.Clear();
                    resp_.mutable_status()->set_code(Status::INTERNAL_ERROR);
                    resp_.mutable_status()->set_message("Failed to perform Scan in cluster");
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
        const WatzupScanRequest* request_;
        LookupResponse lookup_;
        std::vector<std::string> addresses_;
        size_t addr_idx_ = 0;
        std::string current_address_;
        std::unique_ptr<grpc::ClientContext> cctx_;
        std::unique_ptr<grpc::ClientReaderInterface<watzdb::ScanResponse>> reader_;
        watzdb::ScanResponse wresp_;
        WatzupScanResponse resp_;
        bool success_ = false;
        bool error_sent_ = false;
    };

    return new ScanReactor(this, request);
}

bool WatzupProxyImpl::DebugScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                          std::vector<std::pair<std::string, std::string>>& out_kvs,
                          std::string* status_text) {
    if (status_text) *status_text = "Error";
    LookupResponse lookup = LookupKey(start_key, local_cluster_id_);
    if (lookup.status().code() == Status::OK) {
        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        static thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);
        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[local_cluster_id_]);
            grpc::ClientContext cctx;
            watzdb::ScanRequest wreq;
            wreq.set_start_key(start_key);
            wreq.set_end_key(end_key);
            wreq.set_limit(limit);
            auto reader = stub->Scan(&cctx, wreq);
            watzdb::ScanResponse wresp;
            bool any = false;
            while (reader->Read(&wresp)) {
                any = true;
                for (const auto& kv : wresp.kvs()) {
                    std::string text_val;
                    google::protobuf::TextFormat::PrintToString(kv.value(), &text_val);
                    out_kvs.emplace_back(kv.key(), text_val);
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

grpc::ServerReadReactor<WatzupWriteBatchRequest>* WatzupProxyImpl::WriteBatch(grpc::CallbackServerContext* context, WatzupWriteBatchResponse* response) {
    class WriteBatchReactor : public grpc::ServerReadReactor<WatzupWriteBatchRequest> {
    public:
        WriteBatchReactor(WatzupProxyImpl* service, WatzupWriteBatchResponse* response)
            : service_(service), response_(response) {
            start_ = std::chrono::steady_clock::now();
            StartRead(&request_);
        }

        void OnReadDone(bool ok) override {
            if (ok) {
                if (first_) {
                    first_ = false;
                }
                
                for (const auto& p : request_.puts()) {
                    puts_.push_back(p);
                    auto* np = aggregated_req_.add_puts();
                    np->set_key(p.key());
                    *np->mutable_value() = p.value();
                }
                for (const auto& d : request_.deletes()) {
                    deletes_.push_back(d);
                    aggregated_req_.add_deletes(d);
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
                watzdb::WriteBatchRequest req;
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
                g.req.add_deletes(deletes_[j]);
            }

            // 3) Send one WriteBatch per leader
            for (auto& [leader_addr, grp] : groups) {
                auto* wl = service_->GetWatzletStub(leader_addr, *service_->clusters_[service_->local_cluster_id_]);
                grpc::ClientContext cctx;
                watzdb::WriteBatchResponse wresp;
                auto writer = wl->WriteBatch(&cctx, &wresp);
                if (!writer->Write(grp.req)) {
                    FailAndFinish("Watzlet WriteBatch write failed");
                    return;
                }
                writer->WritesDone();
                auto s = writer->Finish();
                if (!s.ok() || wresp.status().code() != Status::OK) {
                    FailAndFinish("Watzlet WriteBatch failed");
                    return;
                }
            }

            response_->mutable_status()->set_code(Status::OK);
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
            RecordProxyRpc("WriteBatch", status, latency_ms, &aggregated_req_, response_);
            Finish(grpc::Status::OK);
        }

        WatzupProxyImpl* service_;
        WatzupWriteBatchResponse* response_;
        WatzupWriteBatchRequest request_;
        bool first_ = true;
        std::vector<KeyValue> puts_;
        std::vector<std::string> deletes_;
        std::chrono::steady_clock::time_point start_;
        WatzupWriteBatchRequest aggregated_req_;
    };

    return new WriteBatchReactor(this, response);
}

WatzupProxyImpl::LastOpDebug WatzupProxyImpl::GetLastOpDebug() {
    std::lock_guard<std::mutex> lock(debug_mutex_);
    return {last_debug_info_.cluster_id, last_debug_info_.watzlet_address, last_debug_info_.forwarded, last_debug_info_.latency_ms};
}

void WatzupProxyImpl::TriggerReport() {
    {
        std::lock_guard<std::mutex> lock(report_mutex_);
        report_immediately_.store(true);
    }
    report_cv_.notify_all();
}

void WatzupProxyImpl::ReportToWatzmann() {
    int retry_delay_ms = 100;
    const int max_retry_delay_ms = 5000;

    while (!stop_reporting_.load()) {
        std::string host_for_advertise;
        do {
            auto cl_st = ConfigUtils::GetClusterConfig(config_, local_cluster_id_);
            if (cl_st.ok() && watzup_id_ >= 0 && watzup_id_ < cl_st->watzup_size()) {
                const auto& wc = cl_st->watzup(watzup_id_);
                if (!wc.hostname().empty()) {
                    host_for_advertise = wc.hostname();
                    break;
                }
            }
            char hn[256];
            gethostname(hn, sizeof(hn));
            host_for_advertise = hn;
        } while(false);
        
        std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(host_for_advertise, rpc_port_);
        std::string web_address = ConfigUtils::GetPublicWebAddress(host_for_advertise, web_port_);

        RegisterWatzupRequest req;
        req.set_watzup_id(watzup_id_);
        req.set_grpc_address(grpc_address);
        req.set_web_address(web_address);

        bool success = false;
        auto it = clusters_.find(local_cluster_id_);
        if (it != clusters_.end()) {
            auto* stub = GetWatzmannStub(local_cluster_id_);
            if (stub) {
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                RegisterWatzupResponse resp;
                auto s = stub->RegisterWatzup(&context, req, &resp);
                success = s.ok() && resp.status().code() == Status::OK;
                
                std::string req_str, res_str;
                google::protobuf::TextFormat::Printer printer;
                printer.SetSingleLineMode(true);
                printer.PrintToString(req, &req_str);
                printer.PrintToString(resp, &res_str);
                Metrics::Get().RecordRpc("Watzmann", "RegisterWatzup", success ? "OK" : "Error", 0.0, req_str, res_str, false);
                
                if (success) {
                    VLOG(1) << "Registered Watzup with Watzmann: " << grpc_address;
                    retry_delay_ms = 100;
                } else {
                    std::string error_msg = s.ok() ? resp.status().message() : s.error_message();
                    if ((s.ok() && resp.status().code() == Status::NOT_LEADER) || 
                        s.error_code() == grpc::StatusCode::FAILED_PRECONDITION ||
                        s.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
                        VLOG(1) << "Watzmann instance was not ready or not leader for Watzup registration, will retry.";
                    } else {
                        LOG(ERROR) << "Failed to register Watzup with Watzmann: " << error_msg 
                                   << " | gRPC Status: " << s.error_code() << ": " << s.error_message()
                                   << " | Response Status: " << resp.status().code() << ": " << resp.status().message()
                                   << " | Request: { watzup_id: " << req.watzup_id()
                                   << ", address: \"" << req.grpc_address() << "\" }";
                    }
                }
            } else {
                // No Watzmann endpoint configured for this cluster; keep success=false and retry later.
                VLOG(1) << "No Watzmann stub available for cluster " << local_cluster_id_ << ", skipping registration attempt.";
            }
        }

        {
            std::unique_lock<std::mutex> lock(report_mutex_);
            auto wait_duration = success ? std::chrono::seconds(heartbeat_interval_sec_) : std::chrono::milliseconds(retry_delay_ms);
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

} // namespace watzdb
