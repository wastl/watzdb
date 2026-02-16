#include "watzmann_service.h"
#include "services/common/metrics.h"
#include "absl/log/log.h"
#include <chrono>
#include <thread>

namespace watzdb {

WatzmannServiceImpl::WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards) 
    : prefix_len_(prefix_len), num_shards_(num_shards) {
}

void WatzmannServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res) {
    Metrics::Get().RecordRpc("Watzmann", method, status, latency_ms, req, res);
}

grpc::Status WatzmannServiceImpl::RegisterWatzlet(grpc::ServerContext* context, const RegisterWatzletRequest* request, RegisterWatzletResponse* response) {
    auto start = std::chrono::steady_clock::now();
    LOG(INFO) << "Watzmann: RegisterWatzlet request from " << request->address();
    
    try {
        if (raft_node_) {
            RaftLogEntry entry;
            entry.set_type(RaftLogEntry::REGISTER);
            entry.mutable_register_request()->CopyFrom(*request);

            auto status = raft_node_->SendEntry(entry);
            if (status.ok()) {
                response->mutable_status()->set_code(Status::OK);
                LOG(INFO) << "Watzmann: RegisterWatzlet successful for " << request->address();
            } else {
                LOG(ERROR) << "Watzmann: Raft error for RegisterWatzlet: " << status.message();
                if (status.code() == absl::StatusCode::kFailedPrecondition) {
                    response->mutable_status()->set_code(Status::NOT_LEADER);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                }
                response->mutable_status()->set_message(std::string(status.message()));
            }
        } else {
            ApplyRegister(*request);
            response->mutable_status()->set_code(Status::OK);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Watzmann: Exception in RegisterWatzlet: " << e.what();
        return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    } catch (...) {
        LOG(ERROR) << "Watzmann: Unknown exception in RegisterWatzlet";
        return grpc::Status(grpc::StatusCode::INTERNAL, "Unknown exception");
    }

    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("RegisterWatzlet", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);

    return grpc::Status::OK;
}

grpc::Status WatzmannServiceImpl::RegisterWatzup(grpc::ServerContext* context, const RegisterWatzupRequest* request, RegisterWatzupResponse* response) {
    auto start = std::chrono::steady_clock::now();
    LOG(INFO) << "Watzmann: RegisterWatzup request from " << request->address();
    
    try {
        if (raft_node_) {
            RaftLogEntry entry;
            entry.set_type(RaftLogEntry::REGISTER_WATZUP);
            entry.mutable_register_watzup_request()->CopyFrom(*request);

            auto status = raft_node_->SendEntry(entry);
            if (status.ok()) {
                response->mutable_status()->set_code(Status::OK);
                LOG(INFO) << "Watzmann: RegisterWatzup successful for " << request->address();
            } else {
                LOG(ERROR) << "Watzmann: Raft error for RegisterWatzup: " << status.message();
                if (status.code() == absl::StatusCode::kFailedPrecondition) {
                    response->mutable_status()->set_code(Status::NOT_LEADER);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                }
                response->mutable_status()->set_message(std::string(status.message()));
            }
        } else {
            ApplyRegisterWatzup(*request);
            response->mutable_status()->set_code(Status::OK);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Watzmann: Exception in RegisterWatzup: " << e.what();
        return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }

    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("RegisterWatzup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);

    return grpc::Status::OK;
}

void WatzmannServiceImpl::ApplyRegister(const RegisterWatzletRequest& request) {
    LOG(INFO) << "Watzmann: Applying RegisterWatzlet for " << request.address() << " (shard " << request.watzlet_id() << ", leader=" << request.is_leader() << ")";
    std::lock_guard<std::mutex> lock(mutex_);
    
    WatzletInfo& info = watzlets_[request.address()];
    info.id = request.watzlet_id();
    info.address = request.address();
    info.web_port = request.web_port();
    info.prom_port = request.prom_port();
    info.last_seen = std::chrono::system_clock::now();
    info.is_leader = request.is_leader();
    
    if (info.is_leader) {
        leaders_[info.id] = info.address;
    }
}

void WatzmannServiceImpl::ApplyRegisterWatzup(const RegisterWatzupRequest& request) {
    LOG(INFO) << "Watzmann: Applying RegisterWatzup for " << request.address() << " (id " << request.watzup_id() << ")";
    std::lock_guard<std::mutex> lock(mutex_);
    WatzupInfo& info = watzups_[std::to_string(request.watzup_id())];
    info.id = request.watzup_id();
    info.address = request.address();
    info.web_port = request.web_port();
    info.prom_port = request.prom_port();
    info.last_seen = std::chrono::system_clock::now();
}

bool WatzmannServiceImpl::IsLeader() {
    return !raft_node_ || raft_node_->isLeader();
}

grpc::Status WatzmannServiceImpl::Lookup(grpc::ServerContext* context, const LookupRequest* request, LookupResponse* response) {
    auto start = std::chrono::steady_clock::now();
    
    std::string prefix;
    if (request->key().size() < (size_t)prefix_len_) {
        prefix = request->key();
    } else {
        prefix = request->key().substr(0, prefix_len_);
    }
    size_t hash = std::hash<std::string>{}(prefix);
    int32_t shard_id = (int32_t)(hash % num_shards_);

    std::lock_guard<std::mutex> lock(mutex_);
    auto it = leaders_.find(shard_id);
    if (it != leaders_.end()) {
        response->set_leader_address(it->second);
        response->mutable_status()->set_code(Status::OK);
    } else {
        response->mutable_status()->set_code(Status::NOT_FOUND);
        response->mutable_status()->set_message("No leader for shard");
    }

    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("Lookup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);

    return grpc::Status::OK;
}

std::map<std::string, WatzletInfo> WatzmannServiceImpl::GetWatzlets() {
    std::lock_guard<std::mutex> lock(mutex_);
    return watzlets_;
}

std::map<std::string, WatzupInfo> WatzmannServiceImpl::GetWatzups() {
    std::lock_guard<std::mutex> lock(mutex_);
    return watzups_;
}

grpc::Status WatzmannServiceImpl::JoinCluster(grpc::ServerContext* context, const WatzmannJoinClusterRequest* request, WatzmannJoinClusterResponse* response) {
    if (!raft_node_) {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("RAFT not enabled");
        return grpc::Status::OK;
    }

    if (!raft_node_->isLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status::OK;
    }

    LOG(INFO) << "Watzmann: Adding server " << request->server_id() << " with endpoint " << request->endpoint();
    nuraft::srv_config srv(request->server_id(), request->endpoint());
    auto result = raft_node_->GetRaftInstance()->add_srv(srv);

    if (result->get_accepted()) {
        int timeout_ms = 10000;
        while (result->get_result_code() == nuraft::cmd_result_code::RESULT_NOT_EXIST_YET && timeout_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            timeout_ms -= 100;
        }
        if (result->get_result_code() == nuraft::cmd_result_code::OK) {
            response->mutable_status()->set_code(Status::OK);
            LOG(INFO) << "Watzmann: Server " << request->server_id() << " successfully added to cluster";
        } else {
            LOG(ERROR) << "Watzmann: RAFT error " << result->get_result_code() << " for JoinCluster";
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT error: " + std::to_string(result->get_result_code()));
        }
    } else {
        LOG(ERROR) << "Watzmann: Add server request rejected";
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("Add server request rejected");
    }

    return grpc::Status::OK;
}

} // namespace watzdb
