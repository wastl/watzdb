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
    auto it = stubs.watzlet_stubs.find(address);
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
            address, grpc::InsecureChannelCredentials(), args, std::move(interceptors));
        ClusterStubs::TimedWatzletStub t;
        t.channel = channel;
        t.stub = Watzlet::NewStub(channel);
        t.last_used = now;
        stubs.watzlet_stubs[address] = std::move(t);
    } else {
        it->second.last_used = now;
    }
    return stubs.watzlet_stubs[address].stub.get();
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

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
    auto s = stub->Lookup(&context, req, &resp);
    if (s.ok()) {
        return resp;
    }
    
    resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
    resp.mutable_status()->set_message("Watzmann Lookup failed: " + s.error_message());
    return resp;
}

grpc::Status WatzupProxyImpl::Get(grpc::ServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) {
    LOG(INFO) << "Watzup: Get called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    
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
                response->set_value(wresp.value());
                response->set_cluster_id(local_cluster_id_);
                response->set_watzlet_address(addr);
                response->set_forwarded(false);
                final_status = grpc::Status::OK;

                {
                    std::lock_guard<std::mutex> lock(debug_mutex_);
                    last_debug_info_ = {local_cluster_id_, addr, false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
                }

                goto record;
            }
        }
    }

    response->mutable_status()->set_code(Status::NOT_FOUND);
    response->mutable_status()->set_message("Key not found in cluster");
    // Return gRPC OK and report error via embedded status to keep service stable in minimal setups
    final_status = grpc::Status::OK;

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Get finished for key: " << request->key() << " with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("Get", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    return final_status;
}

grpc::Status WatzupProxyImpl::Put(grpc::ServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) {
    LOG(INFO) << "Watzup: Put called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    
    LookupResponse lookup = LookupKey(request->key(), local_cluster_id_);
    LOG(INFO) << "Watzup: Put: Lookup for key: " << request->key() << " in cluster: " << local_cluster_id_ << " returned: " << lookup.DebugString();
    
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::PutRequest wreq;
        wreq.set_key(request->key());
        wreq.set_value(request->value());
        watzdb::PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            response->set_cluster_id(local_cluster_id_);
            response->set_watzlet_address(lookup.leader_address());
            response->set_forwarded(false);
            final_status = grpc::Status::OK;

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {local_cluster_id_, lookup.leader_address(), false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            goto record;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Put in cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Put in cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Put finished for key: " << request->key() << " with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("Put", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    return final_status;
}

grpc::Status WatzupProxyImpl::Delete(grpc::ServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) {
    LOG(INFO) << "Watzup: Delete called for key: " << request->key();
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;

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
            final_status = grpc::Status::OK;

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {local_cluster_id_, lookup.leader_address(), false, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            goto record;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Delete in cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Delete in cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Delete finished for key: " << request->key() << " with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("Delete", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    return final_status;
}

grpc::Status WatzupProxyImpl::DeleteRange(grpc::ServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) {
    LOG(INFO) << "Watzup: DeleteRange called for range: [" << request->start_key() << ", " << request->end_key() << ")";
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    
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
            final_status = grpc::Status::OK;
            goto record;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform DeleteRange in cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform DeleteRange in cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: DeleteRange finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("DeleteRange", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    return final_status;
}

grpc::Status WatzupProxyImpl::Scan(grpc::ServerContext* context, const WatzupScanRequest* request, grpc::ServerWriter<WatzupScanResponse>* writer) {
    LOG(INFO) << "Watzup: Scan called for range: [" << request->start_key() << ", " << request->end_key() << ") limit: " << request->limit();
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    
    LookupResponse lookup = LookupKey(request->start_key(), local_cluster_id_);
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
            wreq.set_start_key(request->start_key());
            wreq.set_end_key(request->end_key());
            wreq.set_limit(request->limit());
            
            auto reader = stub->Scan(&cctx, wreq);
            watzdb::ScanResponse wresp;
            bool success = false;
            while (reader->Read(&wresp)) {
                success = true;
                WatzupScanResponse resp;
                resp.mutable_status()->set_code(wresp.status().code());
                for (const auto& kv : wresp.kvs()) {
                    auto* new_kv = resp.add_kvs();
                    new_kv->set_key(kv.key());
                    new_kv->set_value(kv.value());
                }
                writer->Write(resp);
            }
            auto s = reader->Finish();
            if (s.ok() && success) {
                final_status = grpc::Status::OK;
                goto record;
            }
        }
    }

    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Scan in cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Scan finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("Scan", final_status.ok() ? "OK" : "Error", latency_ms, request, nullptr);
    return final_status;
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

grpc::Status WatzupProxyImpl::WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WatzupWriteBatchRequest>* reader, WatzupWriteBatchResponse* response) {
    LOG(INFO) << "Watzup: WriteBatch called";
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    
    WatzupWriteBatchRequest first_req;
    if (!reader->Read(&first_req)) {
        response->mutable_status()->set_code(Status::OK);
        return grpc::Status::OK;
    }

    std::string sample_key;
    if (!first_req.puts().empty()) sample_key = first_req.puts(0).key();
    else if (!first_req.deletes().empty()) sample_key = first_req.deletes(0);
    else {
        response->mutable_status()->set_code(Status::OK);
        return grpc::Status::OK;
    }

    LookupResponse lookup = LookupKey(sample_key, local_cluster_id_);
    if (lookup.status().code() == Status::OK && !lookup.leader_address().empty()) {
        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[local_cluster_id_]);
        grpc::ClientContext cctx;
        watzdb::WriteBatchResponse wresp;
        auto w_writer = stub->WriteBatch(&cctx, &wresp);
        
        auto send_req = [&](const WatzupWriteBatchRequest& r) {
            watzdb::WriteBatchRequest wr;
            for (const auto& p : r.puts()) {
                auto* np = wr.add_puts();
                np->set_key(p.key());
                np->set_value(p.value());
            }
            for (const auto& d : r.deletes()) wr.add_deletes(d);
            return w_writer->Write(wr);
        };

        if (send_req(first_req)) {
            WatzupWriteBatchRequest next_req;
            while (reader->Read(&next_req)) {
                send_req(next_req);
            }
            w_writer->WritesDone();
            auto s = w_writer->Finish();
            if (s.ok() && wresp.status().code() == Status::OK) {
                response->mutable_status()->set_code(Status::OK);
                final_status = grpc::Status::OK;
                goto record;
            }
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform WriteBatch in cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform WriteBatch in cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: WriteBatch finished with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("WriteBatch", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, nullptr, response);
    return final_status;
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
        std::string prom_address = ConfigUtils::GetPublicPromAddress(host_for_advertise, prom_port_);
        
        RegisterWatzupRequest req;
        req.set_watzup_id(watzup_id_);
        req.set_grpc_address(grpc_address);
        req.set_web_address(web_address);
        req.set_prom_address(prom_address);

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
                        s.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
                        VLOG(1) << "Watzmann instance was not leader for Watzup registration, will retry.";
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
