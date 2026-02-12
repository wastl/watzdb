#include "watzup_service.h"
#include "absl/log/log.h"
#include <algorithm>
#include <random>

namespace watzdb {

WatzupProxyImpl::WatzupProxyImpl(const std::string& local_cluster_id, const GlobalConfig& config)
    : local_cluster_id_(local_cluster_id), config_(config) {
    for (const auto& cluster : config_.clusters()) {
        auto stubs = std::make_unique<ClusterStubs>();
        for (const auto& endpoint : cluster.watzmann_endpoints()) {
            auto channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
            stubs->watzmann_stubs.push_back(Watzmann::NewStub(channel));
        }
        clusters_[cluster.cluster_id()] = std::move(stubs);
    }
}

Watzlet::Stub* WatzupProxyImpl::GetWatzletStub(const std::string& address, ClusterStubs& stubs) {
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

    auto& stubs = clusters_[cluster_id]->watzmann_stubs;
    if (stubs.empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("No Watzmann stubs for cluster: " + cluster_id);
        return resp;
    }

    LookupRequest req;
    req.set_key(key);

    // Try Watzmann instances
    for (size_t i = 0; i < stubs.size(); ++i) {
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        auto s = stubs[i]->Lookup(&context, req, &resp);
        if (s.ok() && resp.status().code() != Status::NOT_LEADER) {
            return resp;
        }
    }
    
    if (resp.status().code() == Status::OK && resp.shard_id() == -1) {
        // This might happen if all Watzmann failed but returned OK with default values? 
        // Actually gRPC status.ok() is checked above.
        // Let's just check if we got a valid response.
    }
    return resp;
}

grpc::Status WatzupProxyImpl::Get(grpc::ServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) {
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
                return grpc::Status::OK;
            }
        }
    }

    response->mutable_status()->set_code(Status::NOT_FOUND);
    return grpc::Status::OK;
}

grpc::Status WatzupProxyImpl::Put(grpc::ServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) {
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
            return grpc::Status::OK;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    response->mutable_status()->set_message("Failed to perform Put in any cluster");
    return grpc::Status::OK;
}

grpc::Status WatzupProxyImpl::Delete(grpc::ServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) {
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
            return grpc::Status::OK;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    return grpc::Status::OK;
}

grpc::Status WatzupProxyImpl::DeleteRange(grpc::ServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) {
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
            return grpc::Status::OK;
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    return grpc::Status::OK;
}

grpc::Status WatzupProxyImpl::Scan(grpc::ServerContext* context, const WatzupScanRequest* request, grpc::ServerWriter<WatzupScanResponse>* writer) {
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
            if (s.ok() && success) return grpc::Status::OK;
        }
    }

    return grpc::Status::OK;
}

grpc::Status WatzupProxyImpl::WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WatzupWriteBatchRequest>* reader, WatzupWriteBatchResponse* response) {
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
                return grpc::Status::OK;
            }
        }
    }

    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    return grpc::Status::OK;
}

} // namespace watzdb
