#include "watzlet_service.h"
#include "watzmann.grpc.pb.h"
#include <google/protobuf/text_format.h>
#include "services/common/config/config_utils.h"
#include "services/common/monitoring/metrics.h"
#include "absl/log/log.h"
#include <chrono>
#include <thread>
#include <unistd.h>
#include "services/common/net_util.h"

namespace watzdb {

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, const std::vector<std::string>& watzmann_endpoints, int32_t cluster_id, WatzletConfig::Role role, int32_t watzlet_index)
    : db_(std::move(db)), shard_id_(shard_id), watzlet_index_(watzlet_index), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), role_(role) {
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

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::unique_ptr<Watzmann::StubInterface> watzmann_stub, int32_t cluster_id, WatzletConfig::Role role, int32_t watzlet_index)
    : db_(std::move(db)), shard_id_(shard_id), watzlet_index_(watzlet_index), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), watzmann_stub_(std::move(watzmann_stub)), role_(role) {
    if (watzmann_stub_) {
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::~WatzletServiceImpl() {
    stop_reporting_.store(true);
    report_cv_.notify_all();
    if (reporting_thread_.joinable()) reporting_thread_.join();
}

void WatzletServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const std::string& req_text, const std::string& res_text) {
    Metrics::Get().RecordRpc("Watzlet", method, status, latency_ms, req_text, res_text);
}

bool WatzletServiceImpl::IsCorrectShard(const std::string& key) {
    if (num_shards_ <= 1) return true;
    std::string prefix;
    if (key.size() < (size_t)prefix_len_) {
        prefix = key;
    } else {
        prefix = key.substr(0, prefix_len_);
    }
    size_t hash = std::hash<std::string>{}(prefix);
    return (int32_t)(hash % num_shards_) == shard_id_;
}

bool WatzletServiceImpl::IsLeader() {
    if (force_leader_for_tests_.load()) return true;
    return raft_node_ && raft_node_->isLeader();
}

grpc::Status WatzletServiceImpl::Put(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) {
    auto start = std::chrono::steady_clock::now();
    auto status = PutInternal(context, request, response);
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

    std::string req_text, res_text;
    google::protobuf::TextFormat::Printer printer;
    printer.SetSingleLineMode(true);
    printer.PrintToString(*request, &req_text);
    printer.PrintToString(*response, &res_text);
    RecordMetrics("Put", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, req_text, res_text);
    return status;
}

grpc::Status WatzletServiceImpl::PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        // Keep gRPC OK in minimal setups; report error via embedded status
        return grpc::Status::OK;
    }

    if (raft_node_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::PUT);
        *entry.mutable_put() = *request;

        auto status = raft_node_->SendEntry(entry);
        if (status.ok()) {
            response->mutable_status()->set_code(Status::OK);
        } else {
            if (status.code() == absl::StatusCode::kFailedPrecondition) {
                response->mutable_status()->set_code(Status::LEADER_REDIRECT);
                // Try to resolve leader via Watzmann Lookup
                if (watzmann_stub_) {
                    LookupRequest lreq;
                    lreq.set_key(request->key());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
                // Keep gRPC OK; client inspects embedded status
                return grpc::Status::OK;
            }
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message(std::string(status.message()));
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->Put(rocksdb::WriteOptions(), request->key(), request->value());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
        // Keep gRPC OK; client inspects embedded status
        return grpc::Status::OK;
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Get(grpc::ServerContext* context, const GetRequest* request, GetResponse* response) {
    if (!IsCorrectShard(request->key())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
        return grpc::Status::OK;
    }
    // Witnesses do not store data; always redirect to leader
    if (role_ == WatzletConfig::WITNESS) {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->key());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
        return grpc::Status::OK;
    }
    std::string value;
    rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), request->key(), &value);
    if (s.ok()) {
        response->set_value(value);
        response->mutable_status()->set_code(Status::OK);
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

    if (raft_node_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE);
        *entry.mutable_delete_() = *request;

        auto status = raft_node_->SendEntry(entry);
        if (status.ok()) {
            response->mutable_status()->set_code(Status::OK);
        } else {
            if (status.code() == absl::StatusCode::kFailedPrecondition) {
                response->mutable_status()->set_code(Status::LEADER_REDIRECT);
                if (watzmann_stub_) {
                    LookupRequest lreq;
                    lreq.set_key(request->key());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
                return grpc::Status::OK;
            }
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message(std::string(status.message()));
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->Delete(rocksdb::WriteOptions(), request->key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->key());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
        return grpc::Status::OK;
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::DeleteRange(grpc::ServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) {
    if (raft_node_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::DELETE_RANGE);
        *entry.mutable_delete_range() = *request;

        auto status = raft_node_->SendEntry(entry);
        if (status.ok()) {
            response->mutable_status()->set_code(Status::OK);
        } else {
            if (status.code() == absl::StatusCode::kFailedPrecondition) {
                response->mutable_status()->set_code(Status::LEADER_REDIRECT);
                if (watzmann_stub_) {
                    LookupRequest lreq;
                    lreq.set_key(request->start_key());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
                return grpc::Status::OK;
            }
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message(std::string(status.message()));
        }
    } else if (force_leader_for_tests_.load()) {
        rocksdb::Status s = db_->DeleteRange(rocksdb::WriteOptions(), db_->DefaultColumnFamily(), request->start_key(), request->end_key());
        if (s.ok()) response->mutable_status()->set_code(Status::OK);
        else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
    } else {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->start_key());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
        return grpc::Status::OK;
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::Scan(grpc::ServerContext* context, const ScanRequest* request, grpc::ServerWriter<ScanResponse>* writer) {
    if (role_ == WatzletConfig::WITNESS) {
        ScanResponse resp;
        resp.mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->start_key());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                resp.mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
        writer->Write(resp);
        return grpc::Status::OK;
    }
    auto it_ptr = std::unique_ptr<rocksdb::Iterator>(db_->NewIterator(rocksdb::ReadOptions()));
    int count = 0;
    ScanResponse response;
    for (it_ptr->Seek(request->start_key()); it_ptr->Valid() && it_ptr->key().ToString() <= request->end_key(); it_ptr->Next()) {
        auto* kv = response.add_kvs();
        kv->set_key(it_ptr->key().ToString());
        kv->set_value(it_ptr->value().ToString());
        if (++count >= 100) {
            response.mutable_status()->set_code(Status::OK);
            writer->Write(response);
            response.Clear();
            count = 0;
        }
    }
    if (count > 0) {
        response.mutable_status()->set_code(Status::OK);
        writer->Write(response);
    }
    return grpc::Status::OK;
}

grpc::Status WatzletServiceImpl::WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WriteBatchRequest>* reader, WriteBatchResponse* response) {
    if (!IsLeader()) {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            // Cannot know an exact key; use start of last request if any, or leave hint empty
            LookupRequest lreq;
            lreq.set_key("");
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
        return grpc::Status::OK;
    }
    
    if (raft_node_) {
        RaftLogEntry entry;
        entry.set_type(RaftLogEntry::WRITE_BATCH);
        WriteBatchRequest req;
        while (reader->Read(&req)) {
            for (const auto& put : req.puts()) *entry.mutable_write_batch()->add_puts() = put;
            for (const auto& del : req.deletes()) entry.mutable_write_batch()->add_deletes(del);
        }
        auto status = raft_node_->SendEntry(entry);
        if (status.ok()) {
            response->mutable_status()->set_code(Status::OK);
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message(std::string(status.message()));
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
    if (!raft_node_) {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("RAFT not initialized");
        return grpc::Status::OK;
    }

    LOG(INFO) << "Watzlet: Adding server " << request->server_id() << " with endpoint " << request->endpoint();
    auto status = raft_node_->JoinCluster(request->server_id(), request->endpoint());
    
    if (status.ok()) {
        response->mutable_status()->set_code(Status::OK);
    } else {
        LOG(ERROR) << "Watzlet: RAFT error " << status.message() << " for JoinCluster";
        if (status.code() == absl::StatusCode::kFailedPrecondition) {
            response->mutable_status()->set_code(Status::NOT_LEADER);
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        }
        response->mutable_status()->set_message(std::string(status.message()));
    }

    return grpc::Status::OK;
}

void WatzletServiceImpl::TriggerReport() {
    {
        std::lock_guard<std::mutex> lock(report_mutex_);
        report_immediately_.store(true);
    }
    report_cv_.notify_all();
}

void WatzletServiceImpl::SetWatzmannEndpoints(const std::vector<std::string>& watzmann_endpoints) {
    if (watzmann_endpoints.empty()) return;
    std::string target;
    if (watzmann_endpoints.size() > 1) {
        target = FormatMultiTarget(watzmann_endpoints);
    } else {
        target = ResolveToIp(watzmann_endpoints[0]);
    }
    if (!target.empty() && target.find(':') != std::string::npos && target.find("ipv4:") == std::string::npos) {
        target = "ipv4:" + target;
    }
    LOG(INFO) << "Watzlet updating Watzmann target: " << target;
    
    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
    watzmann_stub_ = Watzmann::NewStub(channel);
}

void WatzletServiceImpl::ReportToWatzmann() {
    int retry_delay_ms = 100;
    const int max_retry_delay_ms = 5000;

    while (!stop_reporting_.load()) {
        bool success = false;
        if (watzmann_stub_) {
            RegisterWatzletRequest req;
            req.set_shard_id(shard_id_);
            req.set_watzlet_id(watzlet_index_);
            
            char hostname[256];
            gethostname(hostname, sizeof(hostname));
            std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(hostname, rpc_port_);
            std::string web_address = ConfigUtils::GetPublicWebAddress(hostname, web_port_);

            req.set_grpc_address(grpc_address);
            req.set_web_address(web_address);

            bool current_leader = IsLeader();
            req.set_is_leader(current_leader);
            req.set_role(role_ == WatzletConfig::WITNESS ? "WITNESS" : "REPLICA");
            
            // Only report if we are leader or if leadership changed, or if we are retrying a failure
            if (current_leader || current_leader != last_leader_state_ || retry_delay_ms > 100) {
                RegisterWatzletResponse resp;
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
                auto status = watzmann_stub_->RegisterWatzlet(&context, req, &resp);
                
                if (status.ok() && resp.status().code() == Status::OK) {
                    success = true;
                    last_leader_state_ = current_leader;
                    retry_delay_ms = 100;
                    VLOG(1) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " successfully registered";
                } else {
                    std::string error_msg = status.ok() ? resp.status().message() : status.error_message();
                    // Handle NOT_LEADER as a silent retryable event
                    if ((status.ok() && resp.status().code() == Status::NOT_LEADER) || 
                        status.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
                        VLOG(1) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ 
                                << " registration failed: Watzmann not leader. Will retry.";
                    } else {
                        LOG(WARNING) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ 
                                     << " failed to report to Watzmann: " << error_msg 
                                     << " (gRPC: " << status.error_code() << ")";
                    }
                }
            } else {
                // Not leader and no change, count as success to sleep full interval
                success = true;
            }
        }

        {
            std::unique_lock<std::mutex> lock(report_mutex_);
            auto wait_duration = success ? std::chrono::seconds(heartbeat_interval_sec_) : std::chrono::milliseconds(retry_delay_ms);
            report_cv_.wait_for(lock, wait_duration, [this]() {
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
