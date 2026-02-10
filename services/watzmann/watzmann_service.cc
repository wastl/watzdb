#include "watzmann_service.h"
#include <chrono>

namespace watzdb {

WatzmannServiceImpl::WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards, prometheus::Registry* reg) 
    : prefix_len_(prefix_len), num_shards_(num_shards) {
    if (reg) {
        auto& family = prometheus::BuildCounter().Name("watzdb_watzmann_rpc_requests_total").Help("Total Watzmann RPC requests").Register(*reg);
        rpc_counter_ = &family;
    }
}

grpc::Status WatzmannServiceImpl::Register(grpc::ServerContext* context, const RegisterRequest* request, RegisterResponse* response) {
    if (rpc_counter_) rpc_counter_->Add({{"method", "Register"}}).Increment();
    std::lock_guard<std::mutex> lock(mutex_);
    WatzletInfo& info = watzlets_[request->watzlet_id()];
    info.id = request->watzlet_id();
    info.address = request->address();
    info.num_keys = request->num_keys();
    info.data_size = request->data_size();
    info.is_leader = request->is_leader();
    info.last_seen = std::chrono::system_clock::now();

    if (info.is_leader) {
        leaders_[request->watzlet_id()] = request->address();
    }

    response->mutable_status()->set_code(Status::OK);
    return grpc::Status::OK;
}

grpc::Status WatzmannServiceImpl::Lookup(grpc::ServerContext* context, const LookupRequest* request, LookupResponse* response) {
    if (rpc_counter_) rpc_counter_->Add({{"method", "Lookup"}}).Increment();
    
    // Hash key to determine shard
    std::string prefix = request->key().substr(0, prefix_len_);
    size_t hash = std::hash<std::string>{}(prefix);
    
    // Determine shard ID based on total registered shards or a fixed count if needed.
    // Initial requirement says "fixed number of watzlets". 
    // Let's assume 5 shards for now as per integration tests, but we should ideally know the max shard id.
    // For now, let's stick with 5 to be consistent with tests.
    int32_t shard_id = hash % num_shards_; 

    response->set_shard_id(shard_id);
    std::lock_guard<std::mutex> lock(mutex_);
    
    bool found_any = false;
    if (leaders_.count(shard_id)) {
        response->set_leader_address(leaders_[shard_id]);
        found_any = true;
    }
    
    for (const auto& [id, info] : watzlets_) {
        if (info.id == shard_id) {
            found_any = true;
            if (!info.is_leader) {
                response->add_follower_addresses(info.address);
            }
        }
    }

    if (!found_any) {
        response->mutable_status()->set_code(Status::NOT_FOUND);
        response->mutable_status()->set_message("No nodes found for shard " + std::to_string(shard_id));
    } else {
        response->mutable_status()->set_code(Status::OK);
    }
    
    return grpc::Status::OK;
}

std::map<int32_t, WatzletInfo> WatzmannServiceImpl::GetWatzlets() {
    std::lock_guard<std::mutex> lock(mutex_);
    return watzlets_;
}

} // namespace watzdb
