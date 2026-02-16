#include "watzmann_service.h"
#include "raft.pb.h"
#include "services/common/metrics.h"
#include "absl/log/log.h"
#include <chrono>
#include <thread>

namespace watzdb {

WatzmannServiceImpl::WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards, std::shared_ptr<RaftInterface> raft) 
    : prefix_len_(prefix_len), num_shards_(num_shards), raft_instance_(raft) {
}

void WatzmannServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res) {
    Metrics::Get().RecordRpc("Watzmann", method, status, latency_ms, req, res);
}

grpc::Status WatzmannServiceImpl::RegisterWatzlet(grpc::ServerContext* context, const RegisterWatzletRequest* request, RegisterWatzletResponse* response) {
    auto start = std::chrono::steady_clock::now();
    LOG(INFO) << "Watzmann: RegisterWatzlet request from " << request->address();
    
    try {
        if (raft_instance_) {
            if (!raft_instance_->is_leader()) {
                VLOG(1) << "Watzmann ignoring RegisterWatzlet request: not leader";
                response->mutable_status()->set_code(Status::NOT_LEADER);
                return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
            }

            LOG(INFO) << "Watzmann: RAFT leader, appending entry";
            RaftLogEntry entry;
            entry.set_type(RaftLogEntry::REGISTER);
            entry.mutable_register_request()->CopyFrom(*request);

            std::string serialized;
            if (!entry.SerializeToString(&serialized)) {
                LOG(ERROR) << "Watzmann: Failed to serialize RegisterWatzlet request";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("Serialization failed");
                return grpc::Status::OK;
            }

            nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
            buf->put(serialized);
            
            LOG(INFO) << "Watzmann: Appending entry of size " << buf->size();
            auto result = raft_instance_->append_entries({buf});

            if (!result) {
                LOG(ERROR) << "Watzmann: RAFT append_entries returned null result";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT internal error");
                return grpc::Status::OK;
            }

            if (result->get_accepted()) {
                LOG(INFO) << "Watzmann: RAFT request accepted, waiting for consensus...";
                auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
                auto future = promise->get_future();
                result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                    promise->set_value(res.get_result_code());
                });

                if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                    auto code = future.get();
                    if (code == nuraft::cmd_result_code::OK) {
                        response->mutable_status()->set_code(Status::OK);
                        LOG(INFO) << "Watzmann: RegisterWatzlet successful for " << request->address();
                    } else {
                        LOG(ERROR) << "Watzmann: RAFT error " << code << " for RegisterWatzlet";
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                    }
                } else {
                    LOG(ERROR) << "Watzmann: RAFT timeout for RegisterWatzlet";
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT timeout");
                }
            } else {
                LOG(ERROR) << "Watzmann: RAFT request not accepted for RegisterWatzlet";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT request not accepted");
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
    try {
        RecordMetrics("RegisterWatzlet", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    } catch (...) {
        LOG(WARNING) << "Watzmann: Failed to record metrics for RegisterWatzlet";
    }

    return grpc::Status::OK;
}

grpc::Status WatzmannServiceImpl::RegisterWatzup(grpc::ServerContext* context, const RegisterWatzupRequest* request, RegisterWatzupResponse* response) {
    auto start = std::chrono::steady_clock::now();
    LOG(INFO) << "Watzmann: RegisterWatzup request from " << request->address();
    
    try {
        if (raft_instance_) {
            if (!raft_instance_->is_leader()) {
                VLOG(1) << "Watzmann ignoring RegisterWatzup request: not leader";
                response->mutable_status()->set_code(Status::NOT_LEADER);
                return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
            }

            RaftLogEntry entry;
            entry.set_type(RaftLogEntry::REGISTER_WATZUP);
            entry.mutable_register_watzup_request()->CopyFrom(*request);

            std::string serialized;
            if (!entry.SerializeToString(&serialized)) {
                LOG(ERROR) << "Watzmann: Failed to serialize RegisterWatzup request";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("Serialization failed");
                return grpc::Status::OK;
            }

            nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
            buf->put(serialized);
            
            LOG(INFO) << "Watzmann: Appending entry (Watzup) of size " << buf->size();
            auto result = raft_instance_->append_entries({buf});

            if (!result) {
                LOG(ERROR) << "Watzmann: RAFT append_entries returned null result";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT internal error");
                return grpc::Status::OK;
            }

            if (result->get_accepted()) {
                LOG(INFO) << "Watzmann: RAFT request accepted (Watzup), waiting for consensus...";
                auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
                auto future = promise->get_future();
                result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                    promise->set_value(res.get_result_code());
                });

                if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                    auto code = future.get();
                    if (code == nuraft::cmd_result_code::OK) {
                        response->mutable_status()->set_code(Status::OK);
                        LOG(INFO) << "Watzmann: RegisterWatzup successful for " << request->address();
                    } else {
                        LOG(ERROR) << "Watzmann: RAFT error " << code << " for RegisterWatzup";
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                    }
                } else {
                    LOG(ERROR) << "Watzmann: RAFT timeout for RegisterWatzup";
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT timeout");
                }
            } else {
                LOG(ERROR) << "Watzmann: RAFT request not accepted for RegisterWatzup";
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT request not accepted");
            }
        } else {
            ApplyRegisterWatzup(*request);
            response->mutable_status()->set_code(Status::OK);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Watzmann: Exception in RegisterWatzup: " << e.what();
        return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    } catch (...) {
        LOG(ERROR) << "Watzmann: Unknown exception in RegisterWatzup";
        return grpc::Status(grpc::StatusCode::INTERNAL, "Unknown exception");
    }

    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    try {
        RecordMetrics("RegisterWatzup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    } catch (...) {
        LOG(WARNING) << "Watzmann: Failed to record metrics for RegisterWatzup";
    }

    return grpc::Status::OK;
}

void WatzmannServiceImpl::ApplyRegister(const RegisterWatzletRequest& request) {
    LOG(INFO) << "Watzmann: Applying RegisterWatzlet for " << request.address() << " (shard " << request.watzlet_id() << ", leader=" << request.is_leader() << ")";
    std::lock_guard<std::mutex> lock(mutex_);
    
    // If it's a leader, update the leaders_ map FIRST to avoid race conditions in Lookup
    if (request.is_leader()) {
        leaders_[request.watzlet_id()] = request.address();
    }

    WatzletInfo& info = watzlets_[request.address()];
    info.id = request.watzlet_id();
    info.unique_id = request.address();
    info.address = request.address();
    info.web_port = request.web_port();
    info.prom_port = request.prom_port();
    info.num_keys = request.num_keys();
    info.data_size = request.data_size();
    info.is_leader = request.is_leader();
    info.last_seen = std::chrono::system_clock::now();
    
    LOG(INFO) << "Watzmann: Updated state for " << request.address() << "; " << leaders_.size() << " leaders, " << watzlets_.size() << " watzlets total";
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
    return !raft_instance_ || raft_instance_->is_leader();
}

grpc::Status WatzmannServiceImpl::Lookup(grpc::ServerContext* context, const LookupRequest* request, LookupResponse* response) {
    auto start = std::chrono::steady_clock::now();
    
    // Hash key to determine shard
    std::string prefix;
    if (request->key().length() < (size_t)prefix_len_) {
        prefix = request->key();
    } else {
        prefix = request->key().substr(0, prefix_len_);
    }
    size_t hash = std::hash<std::string>{}(prefix);
    
    // Determine shard ID based on total registered shards or a fixed count if needed.
    // Initial requirement says "fixed number of watzlets". 
    // Let's assume 5 shards for now as per integration tests, but we should ideally know the max shard id.
    // For now, let's stick with 5 to be consistent with tests.
    int32_t shard_id = hash % num_shards_; 

    response->set_shard_id(shard_id);
    std::lock_guard<std::mutex> lock(mutex_);

    LOG(INFO) << "Watzmann: Lookup for shard " << shard_id << " (" << request->key() << "); " << leaders_.size() << " leaders, " << watzlets_.size() << " watzlets total";
    if (watzlets_.empty()) {
        LOG(WARNING) << "Watzmann: Lookup failed - watzlets_ map is empty! Replication might have failed.";
    }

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
    if (!raft_instance_) {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("RAFT not enabled");
        return grpc::Status::OK;
    }

    if (!raft_instance_->is_leader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status::OK;
    }

    LOG(INFO) << "Watzmann: Adding server " << request->server_id() << " with endpoint " << request->endpoint();
    nuraft::srv_config srv(request->server_id(), request->endpoint());
    auto result = raft_instance_->add_srv(srv);

    if (result->get_accepted()) {
        int timeout_ms = 10000; // 10 seconds timeout for server addition
        while (result->get_result_code() == nuraft::cmd_result_code::RESULT_NOT_EXIST_YET && timeout_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            timeout_ms -= 100;
        }
        if (result->get_result_code() == nuraft::cmd_result_code::OK) {
            response->mutable_status()->set_code(Status::OK);
            LOG(INFO) << "Watzmann: Server " << request->server_id() << " successfully added to cluster";
        } else {
            LOG(ERROR) << "Watzmann: RAFT error " << result->get_result_code() << " for JoinCluster (server " << request->server_id() << ")";
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT error: " + std::to_string(result->get_result_code()));
        }
    } else {
        LOG(ERROR) << "Watzmann: Add server request rejected for server " << request->server_id();
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("Add server request rejected");
    }

    return grpc::Status::OK;
}

} // namespace watzdb
