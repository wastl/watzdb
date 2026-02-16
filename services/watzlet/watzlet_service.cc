#include "watzlet_service.h"
#include "watzmann.grpc.pb.h"
#include "services/common/metrics.h"
#include "absl/log/log.h"
#include <chrono>
#include <thread>
#include <unistd.h>
#include "services/common/net_util.h"

namespace watzdb {

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::shared_ptr<RaftInterface> raft, const std::vector<std::string>& watzmann_endpoints, const std::string& cluster_id)
    : db_(std::move(db)), shard_id_(shard_id), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), raft_instance_(raft) {
    
    if (!watzmann_endpoints.empty()) {
        std::string target;
        if (watzmann_endpoints.size() > 1) {
            target = FormatMultiTarget(watzmann_endpoints);
        } else {
            target = ResolveToIp(watzmann_endpoints[0]);
        }
        if (!target.empty() && target.find(':') != std::string::npos && target.find("ipv4:") == std::string::npos) {
            target = "ipv4:" + target;
        }
        LOG(INFO) << "Watzlet connecting to Watzmann via target: " << target;
        
        grpc::ChannelArguments args;
        args.SetLoadBalancingPolicyName("round_robin");
        auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
        watzmann_stub_ = Watzmann::NewStub(channel);
        
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::shared_ptr<RaftInterface> raft, std::unique_ptr<Watzmann::StubInterface> watzmann_stub, const std::string& cluster_id)
    : db_(std::move(db)), shard_id_(shard_id), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), raft_instance_(raft), watzmann_stub_(std::move(watzmann_stub)) {
    if (watzmann_stub_) {
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::~WatzletServiceImpl() {
    stop_reporting_.store(true);
    if (reporting_thread_.joinable()) {
        reporting_thread_.join();
    }
}

void WatzletServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const google::protobuf::Message* req, const google::protobuf::Message* res) {
    Metrics::Get().RecordRpc("Watzlet", method, status, latency_ms, req, res, true);
}

bool WatzletServiceImpl::IsCorrectShard(const std::string& key) {
    std::string prefix;
    if (key.length() < (size_t)prefix_len_) {
        prefix = key;
    } else {
        prefix = key.substr(0, prefix_len_);
    }
    size_t hash = std::hash<std::string>{}(prefix);
    return (int32_t)(hash % num_shards_) == shard_id_;
}

bool WatzletServiceImpl::IsLeader() {
    if (force_leader_for_tests_.load()) return true;
    return raft_instance_ && raft_instance_->is_leader();
}

grpc::Status WatzletServiceImpl::Put(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) {
    auto start = std::chrono::steady_clock::now();
    auto status = PutInternal(context, request, response);
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("Put", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, request, response);
    return status;
}

grpc::Status WatzletServiceImpl::PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status(grpc::StatusCode::OUT_OF_RANGE, "Key not in shard range");
    }
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }

    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::PUT);
        *entry.mutable_put() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
        buf->put(serialized);
        
        auto result = raft_instance_->append_entries({buf});
        if (result->get_accepted()) {
            // Wait for consensus
            auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
            auto future = promise->get_future();
            result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                promise->set_value(res.get_result_code());
            });

            if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                auto code = future.get();
                if (code == nuraft::cmd_result_code::OK) {
                    response->mutable_status()->set_code(Status::OK);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT timeout");
            }
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT request not accepted (likely leadership loss)");
        }
    } else if (force_leader_for_tests_.load()) {
        // Direct write to DB for testing when raft is missing
        rocksdb::Status s = db_->Put(rocksdb::WriteOptions(), request->key(), request->value());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Get(grpc::ServerContext* context, const GetRequest* request, GetResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status(grpc::StatusCode::OUT_OF_RANGE, "Key not in shard range");
    }
    std::string value;
    rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), request->key(), &value);
    if (s.ok()) {
        response->mutable_status()->set_code(Status::OK);
        response->set_value(value);
    } else if (s.IsNotFound()) {
        response->mutable_status()->set_code(Status::NOT_FOUND);
    } else {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Delete(grpc::ServerContext* context, const DeleteRequest* request, DeleteResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status(grpc::StatusCode::OUT_OF_RANGE, "Key not in shard range");
    }
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    
    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE);
        *entry.mutable_delete_() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
        if (result->get_accepted()) {
            auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
            auto future = promise->get_future();
            result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                promise->set_value(res.get_result_code());
            });

            if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                auto code = future.get();
                if (code == nuraft::cmd_result_code::OK) {
                    response->mutable_status()->set_code(Status::OK);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT timeout");
            }
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT request not accepted");
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->Delete(rocksdb::WriteOptions(), request->key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::DeleteRange(grpc::ServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) {
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    
    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE_RANGE);
        *entry.mutable_delete_range() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
        if (result->get_accepted()) {
            auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
            auto future = promise->get_future();
            result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                promise->set_value(res.get_result_code());
            });

            if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready) {
                auto code = future.get();
                if (code == nuraft::cmd_result_code::OK) {
                    response->mutable_status()->set_code(Status::OK);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT timeout");
            }
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT request not accepted");
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->DeleteRange(rocksdb::WriteOptions(), db_->DefaultColumnFamily(), request->start_key(), request->end_key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Scan(grpc::ServerContext* context, const ScanRequest* request, grpc::ServerWriter<ScanResponse>* writer) {
    auto it_ptr = std::unique_ptr<rocksdb::Iterator>(db_->NewIterator(rocksdb::ReadOptions()));
    int count = 0;
    ScanResponse response;
    for (it_ptr->Seek(request->start_key()); it_ptr->Valid() && it_ptr->key().ToString() < request->end_key(); it_ptr->Next()) {
        auto kv = response.add_kvs();
        kv->set_key(it_ptr->key().ToString());
        kv->set_value(it_ptr->value().ToString());
        count++;
        if (count >= 10) {
            writer->Write(response);
            response.Clear();
            count = 0;
        }
        if (request->limit() > 0 && count >= request->limit()) break;
    }
    if (response.kvs_size() > 0) writer->Write(response);
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WriteBatchRequest>* reader, WriteBatchResponse* response) {
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    
    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::WRITE_BATCH);
        WriteBatchRequest req;
        while (reader->Read(&req)) {
            for (const auto& put : req.puts()) *entry.mutable_write_batch()->add_puts() = put;
            for (const auto& del : req.deletes()) entry.mutable_write_batch()->add_deletes(del);
        }
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size() + 1);
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
        if (result->get_accepted()) {
            auto promise = std::make_shared<std::promise<nuraft::cmd_result_code>>();
            auto future = promise->get_future();
            result->when_ready([promise](nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& res, nuraft::ptr<std::exception>&) mutable {
                promise->set_value(res.get_result_code());
            });

            if (future.wait_for(std::chrono::seconds(10)) == std::future_status::ready) {
                auto code = future.get();
                if (code == nuraft::cmd_result_code::OK) {
                    response->mutable_status()->set_code(Status::OK);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response->mutable_status()->set_message("RAFT error: " + std::to_string(code));
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT timeout");
            }
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT request not accepted");
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::WriteBatch batch;
        WriteBatchRequest req;
        while (reader->Read(&req)) {
            for (const auto& put : req.puts()) {
                if (IsCorrectShard(put.key())) {
                    batch.Put(put.key(), put.value());
                }
            }
            for (const auto& del : req.deletes()) {
                if (IsCorrectShard(del)) {
                    batch.Delete(del);
                }
            }
        }
        rocksdb::Status s = db_->Write(rocksdb::WriteOptions(), &batch);
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::JoinCluster(grpc::ServerContext* context, const JoinClusterRequest* request, JoinClusterResponse* response) {
    if (!raft_instance_) {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("RAFT not initialized");
        return grpc::Status::OK;
    }

    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Not leader");
    }

    nuraft::srv_config srv(request->server_id(), request->endpoint());
    auto result = raft_instance_->add_srv(srv);
    
    if (result->get_accepted()) {
        while (result->get_result_code() == nuraft::cmd_result_code::RESULT_NOT_EXIST_YET) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (result->get_result_code() == nuraft::cmd_result_code::OK) {
            response->mutable_status()->set_code(Status::OK);
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT error: " + std::to_string(result->get_result_code()));
        }
    } else {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("Add server request rejected");
    }

    return grpc::Status::OK;
}

void WatzletServiceImpl::TriggerReport() {
    {
        std::lock_guard<std::mutex> lock(report_mutex_);
        report_immediately_.store(true);
    }
    report_cv_.notify_one();
}

void WatzletServiceImpl::ReportToWatzmann() {
    int retry_delay_ms = 100;
    const int max_retry_delay_ms = 5000;

    while (!stop_reporting_.load()) {
        bool current_leader = IsLeader();
        
        // If we are not leader and we were not leader before, we can skip reporting to reduce load
        // unless it's the periodic check (which happens every 5s anyway due to wait_for)
        // or if it was triggered immediately.
        // For now, let's just update last_leader_state_
        last_leader_state_ = current_leader;

        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        
        watzdb::RegisterWatzletRequest request;
        request.set_watzlet_id(shard_id_);
        request.set_cluster_id(cluster_id_);
        request.set_is_leader(current_leader);
        
        // Stats
        uint64_t count = 0;
        rocksdb::Iterator* it = db_->NewIterator(rocksdb::ReadOptions());
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
            count++;
        }
        delete it;
        request.set_num_keys(count);
        
        // Approximate size
        uint64_t size = 0;
        std::string val;
        db_->GetProperty("rocksdb.estimate-live-data-size", &val);
        try { if (!val.empty()) size = std::stoull(val); } catch(...) {}
        request.set_data_size(size);
        
        char hostname[256];
        gethostname(hostname, sizeof(hostname));
        std::string address = public_addr_;
        if (address.empty()) {
            address = std::string(hostname) + ":" + std::to_string(rpc_port_);
        }
        // Ensure address is resolved to IP if it's localhost
        if (address.find("localhost") != std::string::npos) {
            address = ResolveToIp(address);
        }
        request.set_address(address);
        request.set_web_port(web_port_);
        request.set_prom_port(prom_port_);

        watzdb::RegisterWatzletResponse response;
        auto s = watzmann_stub_->RegisterWatzlet(&context, request, &response);
        
        bool success = s.ok() && response.status().code() == Status::OK;
        
        Metrics::Get().RecordRpc("Watzmann", "RegisterWatzlet", success ? "OK" : "Error", 0.0, &request, &response, false);

        if (success) {
            VLOG(1) << "Registered with Watzmann: " << address << " status: " << response.status().code();
            retry_delay_ms = 100; // Reset delay on success
        } else {
            std::string error_msg = s.ok() ? response.status().message() : s.error_message();
            if ((s.ok() && response.status().code() == Status::NOT_LEADER) || 
                s.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
                VLOG(1) << "Watzmann instance was not leader, will retry.";
            } else {
                LOG(ERROR) << "Failed to register with Watzmann: " << error_msg 
                           << " | gRPC Status: " << s.error_code() << ": " << s.error_message()
                           << " | Response Status: " << response.status().code() << ": " << response.status().message()
                           << " | Request: { watzlet_id: " << request.watzlet_id() 
                           << ", cluster_id: \"" << request.cluster_id() << "\""
                           << ", address: \"" << request.address() << "\""
                           << ", is_leader: " << request.is_leader() << " }";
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

        if (!success) {
            retry_delay_ms = std::min(max_retry_delay_ms, retry_delay_ms * 2);
        }
    }
}

} // namespace watzdb
