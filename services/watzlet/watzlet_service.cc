#include "watzlet_service.h"
#include "watzmann.grpc.pb.h"
#include <chrono>
#include <thread>

namespace watzdb {

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, nuraft::ptr<nuraft::raft_server> raft, prometheus::Registry* reg, const std::string& watzmann_addr)
    : db_(std::move(db)), shard_id_(shard_id), prefix_len_(prefix_len), num_shards_(num_shards), raft_instance_(raft), watzmann_addr_(watzmann_addr) {
    if (reg) {
        auto& family = prometheus::BuildCounter().Name("watzdb_rpc_requests_total").Help("Total RPC requests").Register(*reg);
        rpc_counter_ = &family;
        auto& lat_family = prometheus::BuildSummary().Name("watzdb_rpc_latency_seconds").Help("RPC latency").Register(*reg);
        rpc_latency_ = &lat_family;
        auto& err_family = prometheus::BuildCounter().Name("watzdb_rpc_errors_total").Help("Total RPC errors").Register(*reg);
        rpc_error_counter_ = &err_family;
    } else {
        rpc_counter_ = nullptr;
        rpc_latency_ = nullptr;
        rpc_error_counter_ = nullptr;
    }
    
    if (!watzmann_addr_.empty()) {
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::~WatzletServiceImpl() {
    stop_reporting_.store(true);
    if (reporting_thread_.joinable()) {
        reporting_thread_.join();
    }
}

void WatzletServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_s) {
    if (rpc_counter_) rpc_counter_->Add({{"method", method}, {"shard", std::to_string(shard_id_)}}).Increment();
    if (status != "OK" && rpc_error_counter_) rpc_error_counter_->Add({{"method", method}, {"status", status}, {"shard", std::to_string(shard_id_)}}).Increment();
    if (rpc_latency_) rpc_latency_->Add({{"method", method}, {"shard", std::to_string(shard_id_)}}, prometheus::Summary::Quantiles{{0.5, 0.05}, {0.9, 0.01}, {0.99, 0.001}}).Observe(latency_s);
}

bool WatzletServiceImpl::IsCorrectShard(const std::string& key) {
    if (key.length() < (size_t)prefix_len_) return false;
    std::string prefix = key.substr(0, prefix_len_);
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
    std::chrono::duration<double> diff = end - start;
    RecordMetrics("Put", response->status().code() == Status::OK ? "OK" : "Error", diff.count());
    return status;
}

grpc::Status WatzletServiceImpl::PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status::OK;
    }
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status::OK;
    }

    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::PUT);
        *entry.mutable_put() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size());
        buf->put(serialized);
        
        auto result = raft_instance_->append_entries({buf});
        if (result->get_accepted()) {
            // Wait for consensus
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
            response->mutable_status()->set_message("RAFT request not accepted (likely leadership loss)");
        }
    } else if (force_leader_for_tests_.load()) {
        // Direct write to DB for testing when raft is missing
        rocksdb::Status s = db_->Put(rocksdb::WriteOptions(), request->key(), request->value());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Get(grpc::ServerContext* context, const GetRequest* request, GetResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status::OK;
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
        return grpc::Status::OK;
    }
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status::OK;
    }
    
    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE);
        *entry.mutable_delete_() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size());
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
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
            response->mutable_status()->set_message("RAFT request not accepted");
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->Delete(rocksdb::WriteOptions(), request->key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::DeleteRange(grpc::ServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) {
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        return grpc::Status::OK;
    }
    
    if (raft_instance_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE_RANGE);
        *entry.mutable_delete_range() = *request;
        std::string serialized;
        entry.SerializeToString(&serialized);
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size());
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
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
            response->mutable_status()->set_message("RAFT request not accepted");
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->DeleteRange(rocksdb::WriteOptions(), db_->DefaultColumnFamily(), request->start_key(), request->end_key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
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
        return grpc::Status::OK;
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
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(serialized.size());
        buf->put(serialized);
        auto result = raft_instance_->append_entries({buf});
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
        return grpc::Status::OK;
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
    auto channel = grpc::CreateChannel(watzmann_addr_, grpc::InsecureChannelCredentials());
    auto stub = Watzmann::NewStub(channel);

    while (!stop_reporting_.load()) {
        {
            std::unique_lock<std::mutex> lock(report_mutex_);
            report_cv_.wait_for(lock, std::chrono::seconds(5), [this] { 
                return stop_reporting_.load() || report_immediately_.load(); 
            });
            report_immediately_.store(false);
        }

        if (stop_reporting_.load()) break;

        bool current_leader = IsLeader();
        
        // If we are not leader and we were not leader before, we can skip reporting to reduce load
        // unless it's the periodic check (which happens every 5s anyway due to wait_for)
        // or if it was triggered immediately.
        // For now, let's just update last_leader_state_
        last_leader_state_ = current_leader;

        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        
        watzdb::RegisterRequest request;
        request.set_watzlet_id(shard_id_);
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
        
        // We might want to pass our own address here.
        // For now, it's missing but let's assume it's handled or we can add it later if needed.
        
        watzdb::RegisterResponse response;
        auto s = stub->Register(&context, request, &response);
        if (!s.ok()) {
             // If NOT_LEADER, we might want to discover the new leader.
             // But for now, just logging or retrying next time is okay.
        }
    }
}

} // namespace watzdb
