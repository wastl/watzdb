#include "watzup_service.h"
#include "absl/log/log.h"
#include "services/common/metrics.h"
#include "absl/strings/str_format.h"
#include <algorithm>
#include <random>
#include <chrono>
#include <unistd.h>
#include <thread>
#include "services/common/net_util.h"

namespace watzdb {

static void RecordProxyRpc(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res) {
    Metrics::Get().RecordRpc("WatzupProxy", method, status, latency_ms, req, res, true);
}

WatzupProxyImpl::WatzupProxyImpl(const std::string& local_cluster_id, const GlobalConfig& config)
    : local_cluster_id_(local_cluster_id), config_(config) {
    for (const auto& cluster : config_.clusters()) {
        auto stubs = std::make_unique<ClusterStubs>();
        
        std::vector<std::string> endpoints;
        for (const auto& ep : cluster.watzmann_endpoints()) {
            endpoints.push_back(ep);
        }
        std::string target;
        if (endpoints.size() > 1) {
            target = FormatMultiTarget(endpoints);
        } else if (endpoints.size() == 1) {
            target = ResolveToIp(endpoints[0]);
        }
        if (!target.empty() && target.find(':') != std::string::npos && target.find("ipv4:") == std::string::npos) {
            target = "ipv4:" + target;
        }
        LOG(INFO) << "Watzup connecting to Watzmann for cluster " << cluster.cluster_id() << " via target: " << target;
        
        grpc::ChannelArguments args;
        args.SetLoadBalancingPolicyName("round_robin");
        auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
        stubs->watzmann_stub = Watzmann::NewStub(channel);
        
        clusters_[cluster.cluster_id()] = std::move(stubs);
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

Watzlet::StubInterface* WatzupProxyImpl::GetWatzletStub(const std::string& address, ClusterStubs& stubs) {
    std::lock_guard<std::mutex> lock(stubs.mutex);
    if (stubs.watzlet_stubs.find(address) == stubs.watzlet_stubs.end()) {
        auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
        stubs.watzlet_stubs[address] = Watzlet::NewStub(channel);
    }
    return stubs.watzlet_stubs[address].get();
}

LookupResponse WatzupProxyImpl::LookupKey(const std::string& key, const std::string& cluster_id) {
    LookupResponse resp;
    if (clusters_.find(cluster_id) == clusters_.end()) {
        resp.mutable_status()->set_code(Status::NOT_FOUND);
        resp.mutable_status()->set_message("Cluster not found: " + cluster_id);
        return resp;
    }

    auto& stub = clusters_[cluster_id]->watzmann_stub;
    if (!stub) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("No Watzmann stub for cluster: " + cluster_id);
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
    
    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        if (cid != local_cluster_id_) {
            lookup = LookupKey(request->key(), cid);
        }
        
        if (lookup.status().code() != Status::OK) continue;

        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);

        // Shuffle addresses for load balancing
        static thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);

        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[cid]);
            grpc::ClientContext cctx;
            cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            watzdb::GetRequest wreq;
            wreq.set_key(request->key());
            watzdb::GetResponse wresp;
            auto s = stub->Get(&cctx, wreq, &wresp);
            if (s.ok() && wresp.status().code() == Status::OK) {
                response->mutable_status()->set_code(Status::OK);
                response->set_value(wresp.value());
                final_status = grpc::Status::OK;

                {
                    std::lock_guard<std::mutex> lock(debug_mutex_);
                    last_debug_info_ = {cid, addr, cid != local_cluster_id_, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
                }

                goto record;
            }
        }
    }

    response->mutable_status()->set_code(Status::NOT_FOUND);
    response->mutable_status()->set_message("Key not found in any cluster");
    final_status = grpc::Status(grpc::StatusCode::NOT_FOUND, "Key not found in any cluster");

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
    // For writes, we must go to the leader.
    // The requirement says: "if one of the tasks is unavailable it will still need to satisfy the request by forwarding to a different cluster"
    
    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        LookupResponse lookup = LookupKey(request->key(), cid);
        LOG(INFO) << "Watzup: Put: Lookup for key: " << request->key() << " in cluster: " << cid << " returned: " << lookup.DebugString();
        if (lookup.status().code() != Status::OK) continue;
        if (lookup.leader_address().empty()) continue;

        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[cid]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::PutRequest wreq;
        wreq.set_key(request->key());
        wreq.set_value(request->value());
        watzdb::PutResponse wresp;
        auto s = stub->Put(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            final_status = grpc::Status::OK;

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {cid, lookup.leader_address(), cid != local_cluster_id_, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            goto record;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Put in any cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Put in any cluster");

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
    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        LookupResponse lookup = LookupKey(request->key(), cid);
        if (lookup.status().code() != Status::OK) continue;
        if (lookup.leader_address().empty()) continue;

        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[cid]);
        grpc::ClientContext cctx;
        cctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        watzdb::DeleteRequest wreq;
        wreq.set_key(request->key());
        watzdb::DeleteResponse wresp;
        auto s = stub->Delete(&cctx, wreq, &wresp);
        if (s.ok() && wresp.status().code() == Status::OK) {
            response->mutable_status()->set_code(Status::OK);
            final_status = grpc::Status::OK;

            {
                std::lock_guard<std::mutex> lock(debug_mutex_);
                last_debug_info_ = {cid, lookup.leader_address(), cid != local_cluster_id_, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count()};
            }

            goto record;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Delete in any cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Delete in any cluster");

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
    // DeleteRange is tricky because it might span multiple shards.
    // For now, let's assume it's within a shard or we'd need to decompose it.
    // The Watzlet handles it if the keys are in its shard.
    // A proper implementation would need to find all shards covering the range.
    // Given the sharding is by prefix, if start and end have same prefix, it's one shard.
    
    // Simplification: just try to send it to the shard of the start_key in all clusters.
    // This is probably not fully correct if ranges span shards, but fits the current architecture.
    
    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        LookupResponse lookup = LookupKey(request->start_key(), cid);
        if (lookup.status().code() != Status::OK) continue;
        if (lookup.leader_address().empty()) continue;

        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[cid]);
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
    response->mutable_status()->set_message("Failed to perform DeleteRange in any cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform DeleteRange in any cluster");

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
    // Similar to DeleteRange, Scan might span shards.
    // Simplification: scan from the shard of the start_key.
    
    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        LookupResponse lookup = LookupKey(request->start_key(), cid);
        if (lookup.status().code() != Status::OK) continue;

        std::vector<std::string> addresses;
        if (!lookup.leader_address().empty()) addresses.push_back(lookup.leader_address());
        for (const auto& addr : lookup.follower_addresses()) addresses.push_back(addr);
        
        static thread_local std::mt19937 g(std::random_device{}());
        std::shuffle(addresses.begin(), addresses.end(), g);

        for (const auto& addr : addresses) {
            auto stub = GetWatzletStub(addr, *clusters_[cid]);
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

    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform Scan in any cluster");

record:
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    LOG(INFO) << "Watzup: Scan finished for range: [" << request->start_key() << ", " << request->end_key() << ") with status: " << final_status.error_code() << " (" << final_status.error_message() << ")";
    RecordProxyRpc("Scan", final_status.ok() ? "OK" : "Error", latency_ms, request, nullptr);
    return final_status;
}

grpc::Status WatzupProxyImpl::WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WatzupWriteBatchRequest>* reader, WatzupWriteBatchResponse* response) {
    LOG(INFO) << "Watzup: WriteBatch called";
    auto start = std::chrono::steady_clock::now();
    grpc::Status final_status = grpc::Status::OK;
    // WriteBatch is even more complex if it spans multiple shards.
    // For now, let's assume all keys in a batch belong to the same shard (the shard of the first key).
    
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

    std::vector<std::string> clusters_to_try;
    clusters_to_try.push_back(local_cluster_id_);
    for (const auto& cluster : config_.clusters()) {
        if (cluster.cluster_id() != local_cluster_id_) {
            clusters_to_try.push_back(cluster.cluster_id());
        }
    }

    for (const auto& cid : clusters_to_try) {
        LookupResponse lookup = LookupKey(sample_key, cid);
        if (lookup.status().code() != Status::OK || lookup.leader_address().empty()) continue;

        auto stub = GetWatzletStub(lookup.leader_address(), *clusters_[cid]);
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
    response->mutable_status()->set_message("Failed to perform WriteBatch in any cluster");
    final_status = grpc::Status(grpc::StatusCode::INTERNAL, "Failed to perform WriteBatch in any cluster");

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
        char hostname[256];
        gethostname(hostname, sizeof(hostname));
        std::string address = public_addr_;
        if (address.empty()) {
            address = absl::StrFormat("%s:%d", hostname, rpc_port_);
        }
        
        RegisterWatzupRequest req;
        req.set_watzup_id(watzup_id_);
        req.set_address(address);
        req.set_web_port(web_port_);
        req.set_prom_port(prom_port_);
        req.set_cluster_id(local_cluster_id_);

        bool success = false;
        auto it = clusters_.find(local_cluster_id_);
        if (it != clusters_.end()) {
            auto& stub = it->second->watzmann_stub;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            RegisterWatzupResponse resp;
            auto s = stub->RegisterWatzup(&context, req, &resp);
            success = s.ok() && resp.status().code() == Status::OK;
            
            Metrics::Get().RecordRpc("Watzmann", "RegisterWatzup", success ? "OK" : "Error", 0.0, &req, &resp, false);

            if (success) {
                VLOG(1) << "Registered Watzup with Watzmann: " << address;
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
                               << ", cluster_id: \"" << req.cluster_id() << "\""
                               << ", address: \"" << req.address() << "\" }";
                }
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
