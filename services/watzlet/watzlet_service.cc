#include "watzlet_service.h"
#include "build_version.h"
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
    : db_(std::move(db)), shard_id_(shard_id), watzlet_index_(watzlet_index), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), role_(role), watzmann_endpoints_(watzmann_endpoints), task_uuid_(GenerateUuid()) {
    if (!watzmann_endpoints_.empty()) {
        CreateWatzmannStub();
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::unique_ptr<Watzmann::StubInterface> watzmann_stub, int32_t cluster_id, WatzletConfig::Role role, int32_t watzlet_index)
    : db_(std::move(db)), shard_id_(shard_id), watzlet_index_(watzlet_index), cluster_id_(cluster_id), prefix_len_(prefix_len), num_shards_(num_shards), watzmann_stub_(std::move(watzmann_stub)), role_(role), task_uuid_(GenerateUuid()) {
    
    // Default row cache size: 100MB
    row_cache_ = std::make_unique<RowCache>(100 * 1024 * 1024);
    row_cache_->insertion_policy().set_cardinality(100000);

    if (watzmann_stub_) {
        reporting_thread_ = std::thread(&WatzletServiceImpl::ReportToWatzmann, this);
    }
}

WatzletServiceImpl::~WatzletServiceImpl() {
    WaitForActiveReactors();
    stop_reporting_.store(true);
    report_cv_.notify_all();
    if (reporting_thread_.joinable()) reporting_thread_.join();
    UnregisterFromWatzmann();
}

void WatzletServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const std::string& req_text, const std::string& res_text, const std::string& column_family) {
    Metrics::Get().RecordRpc("Watzlet", method, status, latency_ms, true, column_family);
}

bool WatzletServiceImpl::IsCorrectShard(const std::string& key) {
    return IsCorrectShard(key, "");
}

bool WatzletServiceImpl::IsCorrectShard(const std::string& key, const std::string& column_family) {
    if (num_shards_ <= 1) return true;
    std::string prefix_base = column_family.empty() ? key : column_family + ":" + key;
    std::string prefix;
    if (prefix_base.size() < (size_t)prefix_len_) {
        prefix = prefix_base;
    } else {
        prefix = prefix_base.substr(0, prefix_len_);
    }
    size_t hash = std::hash<std::string>{}(prefix);
    return (int32_t)(hash % num_shards_) == shard_id_;
}

bool WatzletServiceImpl::IsLeader() {
    if (force_leader_for_tests_.load()) return true;
    if (raft_node_) return raft_node_->isLeaderInQuorum();
    // For local mode without RAFT, we consider ourselves leader
    return true;
}

void WatzletServiceImpl::SetColumnFamilyHandles(std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*> handles) {
    std::lock_guard<std::mutex> lock(cf_mutex_);
    for (auto& [name, handle] : handles) {
        if (name != rocksdb::kDefaultColumnFamilyName) {
            cf_handles_[name] = std::unique_ptr<rocksdb::ColumnFamilyHandle>(handle);
        }
    }
}

rocksdb::ColumnFamilyHandle* WatzletServiceImpl::GetOrCreateColumnFamily(const std::string& cf_name) {
    if (cf_name.empty()) {
        return db_->DefaultColumnFamily();
    }
    
    std::lock_guard<std::mutex> lock(cf_mutex_);
    auto it = cf_handles_.find(cf_name);
    if (it != cf_handles_.end()) {
        return it->second.get();
    }
    
    rocksdb::ColumnFamilyHandle* handle;
    rocksdb::Status s = db_->CreateColumnFamily(rocksdb::ColumnFamilyOptions(), cf_name, &handle);
    if (!s.ok()) {
        LOG(ERROR) << "Failed to create column family " << cf_name << ": " << s.ToString();
        return nullptr;
    }
    cf_handles_[cf_name] = std::unique_ptr<rocksdb::ColumnFamilyHandle>(handle);
    return handle;
}

grpc::ServerUnaryReactor* WatzletServiceImpl::Put(grpc::CallbackServerContext* context, const PutRequest* request, PutResponse* response) {
    auto* reactor_put = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("Watzlet", "Put");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Watzlet overloaded (max concurrency reached)");
            reactor_put->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Watzlet overloaded"));
            return reactor_put;
        }
    }

    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    auto start = std::chrono::steady_clock::now();
    
    // We can't easily call PutInternal as it uses ServerContext.
    // Let's inline the logic or adapt PutInternal.
    // For now, let's inline the adapted logic.
    
    grpc::Status grpc_status = grpc::Status::OK;
    if (!IsCorrectShard(request->key(), request->column_family())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
    } else if (raft_node_) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::PUT);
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
                    lreq.set_column_family(request->column_family());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    // Propagate deadline if present, otherwise default to 2s
                    if (context->deadline() != std::chrono::system_clock::time_point::max()) {
                        lctx.set_deadline(context->deadline());
                    } else {
                        lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    }
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message(std::string(status.message()));
            }
        }
    } else if (force_leader_for_tests_.load() || true) { // Always allow if not using RAFT
        std::string serialized_value;
        request->value().SerializeToString(&serialized_value);
        auto* cf = GetOrCreateColumnFamily(request->column_family());
        if (!cf) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Failed to get/create column family");
        } else {
            rocksdb::Status s = db_->Put(rocksdb::WriteOptions(), cf, request->key(), serialized_value);
            if (s.ok()) {
                response->mutable_status()->set_code(Status::OK);
                // Invalidate/Update row cache
                if (row_cache_) {
                    row_cache_->remove(request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key());
                }
            }
            else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        }
    } else {
        response->mutable_status()->set_code(Status::NOT_LEADER);
    }

    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

    std::string req_text, res_text;
    google::protobuf::TextFormat::Printer printer;
    printer.PrintToString(*request, &req_text);
    printer.PrintToString(*response, &res_text);
    RecordMetrics("Put", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, req_text, res_text, request->column_family());
    
    PopulateTrace(response->mutable_trace());

    reactor_put->Finish(grpc_status);
    return reactor_put;
}

grpc::ServerUnaryReactor* WatzletServiceImpl::Get(grpc::CallbackServerContext* context, const GetRequest* request, GetResponse* response) {
    auto start = std::chrono::steady_clock::now();
    auto* reactor_get = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("Watzlet", "Get");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Watzlet overloaded (max concurrency reached)");
            reactor_get->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Watzlet overloaded"));
            return reactor_get;
        }
    }

    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    if (!IsCorrectShard(request->key(), request->column_family())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
    } else if (role_ == WatzletConfig::WITNESS) {
        // Witnesses do not store data; always redirect to leader
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->key());
            lreq.set_column_family(request->column_family());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            // Propagate deadline if present, otherwise default to 2s
            if (context->deadline() != std::chrono::system_clock::time_point::max()) {
                lctx.set_deadline(context->deadline());
            } else {
                lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            }
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
    } else {
        // Check row cache
        std::string cache_key = request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key();
        if (cache_config_.enabled() && row_cache_) {
            auto cached = row_cache_->find(cache_key);
            if (cached) {
                LOG(INFO) << "Watzlet: Row cache hit for key: " << request->key() << " in column family: " << request->column_family();
                response->mutable_status()->set_code(Status::OK);
                *response->mutable_value() = *cached;
                PopulateTrace(response->mutable_trace());
                reactor_get->Finish(grpc::Status::OK);
                return reactor_get;
            }
        }

        auto* cf = GetOrCreateColumnFamily(request->column_family());
        if (!cf) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Failed to get/create column family");
            PopulateTrace(response->mutable_trace());
            reactor_get->Finish(grpc::Status::OK);
            return reactor_get;
        }

        std::string serialized_value;
        rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), cf, request->key(), &serialized_value);
        if (s.ok()) {
            if (response->mutable_value()->ParseFromString(serialized_value)) {
                response->mutable_status()->set_code(Status::OK);
                // Populate row cache
                if (cache_config_.enabled() && row_cache_) {
                    row_cache_->insert(cache_key, *response->mutable_value());
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("Failed to parse Value from DB");
            }
        } else if (s.IsNotFound()) {
            response->mutable_status()->set_code(Status::NOT_FOUND);
        } else {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        }
    }
    
    PopulateTrace(response->mutable_trace());
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("Get", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, "", "", request->column_family());

    reactor_get->Finish(grpc::Status::OK);
    return reactor_get;
}

grpc::ServerUnaryReactor* WatzletServiceImpl::Delete(grpc::CallbackServerContext* context, const DeleteRequest* request, DeleteResponse* response) {
    auto start = std::chrono::steady_clock::now();
    auto* reactor_del = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("Watzlet", "Delete");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Watzlet overloaded (max concurrency reached)");
            reactor_del->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Watzlet overloaded"));
            return reactor_del;
        }
    }

    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    if (!IsCorrectShard(request->key(), request->column_family())) {
        response->mutable_status()->set_code(Status::WRONG_SHARD);
    } else if (raft_node_) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::DELETE);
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
                    lreq.set_column_family(request->column_family());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message(std::string(status.message()));
            }
        }
    } else if (force_leader_for_tests_.load()) {
        auto* cf = GetOrCreateColumnFamily(request->column_family());
        if (!cf) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Failed to get/create column family");
        } else {
            rocksdb::Status s = db_->Delete(rocksdb::WriteOptions(), cf, request->key());
            if (s.ok()) {
                response->mutable_status()->set_code(Status::OK);
                // Invalidate row cache
                if (row_cache_) {
                    row_cache_->remove(request->column_family().empty() ? request->key() : request->column_family() + ":" + request->key());
                }
            }
            else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        }
    } else {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->key());
            lreq.set_column_family(request->column_family());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
    }
    
    PopulateTrace(response->mutable_trace());
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("Delete", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, "", "", request->column_family());

    reactor_del->Finish(grpc::Status::OK);
    return reactor_del;
}

grpc::ServerUnaryReactor* WatzletServiceImpl::DeleteRange(grpc::CallbackServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) {
    auto start = std::chrono::steady_clock::now();
    auto* reactor_delr = context->DefaultReactor();
    if (concurrency_limiter_) {
        if (!concurrency_limiter_->TryAcquire()) {
            Metrics::Get().RecordLoadShedding("Watzlet", "DeleteRange");
            response->mutable_status()->set_code(Status::RESOURCE_EXHAUSTED);
            response->mutable_status()->set_message("Watzlet overloaded (max concurrency reached)");
            reactor_delr->Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED, "Watzlet overloaded"));
            return reactor_delr;
        }
    }

    struct Cleanup {
        ConcurrencyLimiter* limiter;
        ~Cleanup() { if (limiter) limiter->Release(); }
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->limiter = concurrency_limiter_.get();

    if (raft_node_) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::DELETE_RANGE);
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
                    lreq.set_column_family(request->column_family());
                    LookupResponse lresp;
                    grpc::ClientContext lctx;
                    lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
                    if (lst.ok() && lresp.status().code() == Status::OK) {
                        response->mutable_status()->set_leader_address(lresp.leader_address());
                    }
                }
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message(std::string(status.message()));
            }
        }
    } else if (force_leader_for_tests_.load()) {
        auto* cf = GetOrCreateColumnFamily(request->column_family());
        if (!cf) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Failed to get/create column family");
        } else {
            rocksdb::Status s = db_->DeleteRange(rocksdb::WriteOptions(), cf, request->start_key(), request->end_key());
            if (s.ok()) response->mutable_status()->set_code(Status::OK);
            else response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        }
    } else {
        response->mutable_status()->set_code(Status::LEADER_REDIRECT);
        if (watzmann_stub_) {
            LookupRequest lreq;
            lreq.set_key(request->start_key());
            lreq.set_column_family(request->column_family());
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto lst = watzmann_stub_->Lookup(&lctx, lreq, &lresp);
            if (lst.ok() && lresp.status().code() == Status::OK) {
                response->mutable_status()->set_leader_address(lresp.leader_address());
            }
        }
    }
    
    PopulateTrace(response->mutable_trace());
    auto end = std::chrono::steady_clock::now();
    double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    RecordMetrics("DeleteRange", response->status().code() == Status::OK ? "OK" : "Error", latency_ms, "", "", request->column_family());

    reactor_delr->Finish(grpc::Status::OK);
    return reactor_delr;
}

grpc::ServerWriteReactor<ScanResponse>* WatzletServiceImpl::Scan(grpc::CallbackServerContext* context, const ScanRequest* request) {
    if (!db_) {
        class FailedScanReactor : public grpc::ServerWriteReactor<ScanResponse> {
        public:
            FailedScanReactor() {
                ScanResponse resp;
                resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
                resp.mutable_status()->set_message("DB not initialized");
                StartWrite(&resp);
                Finish(grpc::Status::OK);
            }
            void OnWriteDone(bool ok) override {}
            void OnDone() override { delete this; }
        };
        return new FailedScanReactor();
    }
    
    class ScanReactor : public grpc::ServerWriteReactor<ScanResponse> {
    public:
        ScanReactor(rocksdb::DB* db, const ScanRequest* request, WatzletServiceImpl* service)
            : db_(db), request_(request), service_(service), it_(nullptr) {
            service_->AddActiveReactor(this);
            if (service_->GetRole() == WatzletConfig::WITNESS) {
                ScanResponse resp;
                resp.mutable_status()->set_code(Status::LEADER_REDIRECT);
                service_->PopulateTrace(resp.mutable_trace());
                StartWrite(&resp);
                return;
            }
            auto* cf = service_->GetOrCreateColumnFamily(request_->column_family());
            if (!cf) {
                ScanResponse resp;
                resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
                resp.mutable_status()->set_message("Failed to get/create column family");
                service_->PopulateTrace(resp.mutable_trace());
                StartWrite(&resp);
                return;
            }
            it_ = std::unique_ptr<rocksdb::Iterator>(db_->NewIterator(rocksdb::ReadOptions(), cf));
            it_->Seek(request_->start_key());
            Next();
        }

        void OnWriteDone(bool ok) override {
            if (ok) {
                Next();
            } else {
                Finish(grpc::Status(grpc::StatusCode::INTERNAL, "Write failed"));
            }
        }

        void OnDone() override {
            service_->RemoveActiveReactor(this);
            delete this; 
        }

    private:
        void Next() {
            if (!it_) { Finish(grpc::Status::OK); return; } // WITNESS/error path: just finish
            response_.Clear();
            int count = 0;
            
            while (it_->Valid() && (request_->end_key().empty() || it_->key().ToString() < request_->end_key()) && count < 100) {
                Value val;
                if (val.ParseFromString(it_->value().ToString())) {
                    LOG(INFO) << "Watzlet Scan: checking key=" << it_->key().ToString() << " value_type=" << val.content_type();
                    if (WatzletSqlEngine::MatchesCondition(val, request_)) {
                        auto* kv = response_.add_kvs();
                        kv->set_key(it_->key().ToString());
                        *kv->mutable_value() = std::move(val);
                        count++;
                    }
                } else {
                    LOG(ERROR) << "Failed to parse Value from DB during Scan for key: " << it_->key().ToString();
                }
                it_->Next();
                total_scanned_++;
                if (request_->limit() > 0 && total_collected_ + count >= request_->limit()) break;
            }

            total_collected_ += count;

            if (count > 0) {
                response_.mutable_status()->set_code(Status::OK);
                service_->PopulateTrace(response_.mutable_trace());
                StartWrite(&response_);
            } else {
                response_.Clear();
                service_->PopulateTrace(response_.mutable_trace());
                Finish(grpc::Status::OK);
            }
        }

        bool MatchesCondition(const Value& val, const ScanRequest* req) {
            return WatzletSqlEngine::MatchesCondition(val, req);
        }

        rocksdb::DB* db_;
        const ScanRequest* request_;
        WatzletServiceImpl* service_;
        std::unique_ptr<rocksdb::Iterator> it_;
        ScanResponse response_;
        int total_collected_ = 0;
        int total_scanned_ = 0;
    };

    return new ScanReactor(db_.get(), request, this);
}

grpc::ServerReadReactor<WriteBatchRequest>* WatzletServiceImpl::WriteBatch(grpc::CallbackServerContext* context, WriteBatchResponse* response) {
    auto start = std::chrono::steady_clock::now();
    class WriteBatchReactor : public grpc::ServerReadReactor<WriteBatchRequest> {
    public:
        WriteBatchReactor(WatzletServiceImpl* service, WriteBatchResponse* response, std::chrono::steady_clock::time_point start)
            : service_(service), response_(response), start_(start) {
            service_->AddActiveReactor(this);
            if (!service_->IsLeader()) {
                response_->mutable_status()->set_code(Status::LEADER_REDIRECT);
                Finish(grpc::Status::OK);
                return;
            }
            StartRead(&request_);
        }

        void OnReadDone(bool ok) override {
            if (ok) {
                for (const auto& put : request_.puts()) {
                    puts_.push_back(put);
                }
                for (const auto& del : request_.deletes()) {
                    deletes_.push_back(del);
                }
                StartRead(&request_);
            } else {
                Process();
            }
        }

        void OnDone() override {
            service_->RemoveActiveReactor(this);
            delete this; 
        }

    private:
        void Process() {
            auto start = std::chrono::steady_clock::now();
            if (service_->raft_node_) {
                RaftAppLogEntry entry;
                entry.set_type(RaftAppLogEntry::WRITE_BATCH);
                *entry.mutable_write_batch() = request_;
                for (const auto& put : puts_) *entry.mutable_write_batch()->add_puts() = put;
                for (const auto& del : deletes_) entry.mutable_write_batch()->add_deletes(del);
                
                auto status = service_->raft_node_->SendEntry(entry);
                if (status.ok()) {
                    response_->mutable_status()->set_code(Status::OK);
                } else {
                    response_->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response_->mutable_status()->set_message(std::string(status.message()));
                }
            } else if (service_->force_leader_for_tests_.load()) {
                auto* cf = service_->GetOrCreateColumnFamily(request_.column_family());
                if (!cf) {
                    response_->mutable_status()->set_code(Status::INTERNAL_ERROR);
                    response_->mutable_status()->set_message("Failed to get/create column family");
                } else {
                    rocksdb::WriteBatch batch;
                    for (const auto& put : puts_) {
                        if (service_->IsCorrectShard(put.key(), request_.column_family())) {
                            std::string serialized_value;
                            put.value().SerializeToString(&serialized_value);
                            batch.Put(cf, put.key(), serialized_value);
                        }
                    }
                    for (const auto& del : deletes_) {
                        if (service_->IsCorrectShard(del, request_.column_family())) {
                            batch.Delete(cf, del);
                        }
                    }
                    rocksdb::Status s = service_->db_->Write(rocksdb::WriteOptions(), &batch);
                    if (s.ok()) {
                        response_->mutable_status()->set_code(Status::OK);
                        // Invalidate row cache for all modified keys
                        if (service_->row_cache_) {
                            for (const auto& put : puts_) {
                                service_->row_cache_->remove(request_.column_family().empty() ? put.key() : request_.column_family() + ":" + put.key());
                            }
                            for (const auto& del : deletes_) {
                                service_->row_cache_->remove(request_.column_family().empty() ? del : request_.column_family() + ":" + del);
                            }
                        }
                    }
                    else response_->mutable_status()->set_code(Status::INTERNAL_ERROR);
                }
            } else {
                response_->mutable_status()->set_code(Status::NOT_LEADER);
            }
            service_->PopulateTrace(response_->mutable_trace());
            auto end = std::chrono::steady_clock::now();
            double latency_ms = std::chrono::duration<double, std::milli>(end - start_).count();
            service_->RecordMetrics("WriteBatch", response_->status().code() == Status::OK ? "OK" : "Error", latency_ms, "", "", request_.column_family());
            Finish(grpc::Status::OK);
        }

        WatzletServiceImpl* service_;
        WriteBatchResponse* response_;
        WriteBatchRequest request_;
        std::vector<KeyValue> puts_;
        std::vector<std::string> deletes_;
        std::chrono::steady_clock::time_point start_;
    };

    return new WriteBatchReactor(this, response, start);
}

grpc::ServerUnaryReactor* WatzletServiceImpl::JoinCluster(grpc::CallbackServerContext* context, const JoinClusterRequest* request, JoinClusterResponse* response) {
    if (!raft_node_) {
        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
        response->mutable_status()->set_message("RAFT not initialized");
    } else {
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
    }

    auto* reactor = context->DefaultReactor();
    reactor->Finish(grpc::Status::OK);
    return reactor;
}

void WatzletServiceImpl::TriggerReport() {
    {
        std::lock_guard lock(report_mutex_);
        report_immediately_.store(true);
    }
    report_cv_.notify_all();
}

void WatzletServiceImpl::SetWatzmannEndpoints(const std::vector<std::string>& endpoints) {
    if (endpoints.empty()) return;
    watzmann_endpoints_ = endpoints;
    CreateWatzmannStub();
}

void WatzletServiceImpl::CreateWatzmannStub() {
    std::lock_guard<std::mutex> lock(watzmann_mutex_);
    if (watzmann_endpoints_.empty()) return;
    
    std::string target;
    if (watzmann_endpoints_.size() > 1) {
        target = FormatMultiTarget(watzmann_endpoints_);
    } else {
        // Use dns:/// for single hostname to enable gRPC native load balancing (e.g. for headless services)
        target = "dns:///" + watzmann_endpoints_[0];
    }
    LOG(INFO) << "Watzlet (re-)creating Watzmann stub via target: " << target;
    watzmann_target_ = target;
    
    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
    args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
    args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 10000);
    auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
    watzmann_stub_ = Watzmann::NewStub(channel);
}

std::string WatzletServiceImpl::GetDbPath() const {
    return db_ ? db_->GetName() : "";
}

void WatzletServiceImpl::SetRaftNode(raft::RaftNode* raft_node) {
    raft_node_ = raft_node;
    if (raft_node_) {
        raft_node_->SetRoleChangeCallback([this](nuraft::srv_role) {
            this->TriggerReport();
        });
    }
}

void WatzletServiceImpl::UnregisterFromWatzmann() {
    if (!watzmann_stub_) return;

    UnregisterWatzletRequest req;
    req.set_shard_id(shard_id_);
    req.set_watzlet_id(watzlet_index_);

    std::string current_hostname;
    if (!hostname_.empty()) {
        current_hostname = hostname_;
    } else {
        char hn[256];
        gethostname(hn, sizeof(hn));
        current_hostname = hn;
    }
    std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(current_hostname, rpc_port_);
    req.set_grpc_address(grpc_address);
    req.set_task_uuid(task_uuid_);

    UnregisterWatzletResponse resp;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
    auto status = watzmann_stub_->UnregisterWatzlet(&context, req, &resp);
    if (status.ok() && resp.status().code() == Status::OK) {
        LOG(INFO) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " successfully unregistered";
    } else {
        LOG(WARNING) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " failed to unregister: "
                     << (status.ok() ? resp.status().message() : status.error_message());
    }
}

void WatzletServiceImpl::PopulateTrace(RequestTrace* trace) {
    if (!trace) return;
    trace->set_cluster_id(cluster_id_);
    trace->set_shard_id(shard_id_);
    trace->set_task_id(watzlet_index_);
    
    std::string current_hostname;
    if (!hostname_.empty()) {
        current_hostname = hostname_;
    } else {
        char hn[256];
        gethostname(hn, sizeof(hn));
        current_hostname = hn;
    }
    std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(current_hostname, rpc_port_);
    trace->set_watzlet_address(grpc_address);
}

void WatzletServiceImpl::SetRowCacheSizeMB(int64_t size_mb) {
    size_t size_bytes = static_cast<size_t>(size_mb) * 1024 * 1024;
    if (row_cache_) {
        row_cache_->update_constraint(size_bytes);
    } else {
        row_cache_ = std::make_unique<RowCache>(size_bytes);
    }
    
    if (row_cache_ && cache_config_.insertion_cardinality() > 0) {
        row_cache_->insertion_policy().set_cardinality(cache_config_.insertion_cardinality());
    }
}

void WatzletServiceImpl::SetRegistry(std::shared_ptr<prometheus::Registry> registry) {
    registry_ = registry;
    if (registry_) {
        auto& hit_rate_family = prometheus::BuildGauge()
            .Name("watzlet_cache_hit_rate")
            .Help("Cache hit rate")
            .Register(*registry_);
        cache_hit_rate_gauge_ = &hit_rate_family.Add({});

        auto& byte_hit_rate_family = prometheus::BuildGauge()
            .Name("watzlet_cache_byte_hit_rate")
            .Help("Cache byte hit rate")
            .Register(*registry_);
        cache_byte_hit_rate_gauge_ = &byte_hit_rate_family.Add({});

        auto& items_family = prometheus::BuildGauge()
            .Name("watzlet_cache_items")
            .Help("Number of items in cache")
            .Register(*registry_);
        cache_items_gauge_ = &items_family.Add({});
    }
}

void WatzletServiceImpl::ReportToWatzmann() {
    int retry_delay_ms = 100;

    while (!stop_reporting_.load()) {
        bool success = false;
        if (watzmann_stub_) {
            RegisterWatzletRequest req;
            req.set_shard_id(shard_id_);
            req.set_watzlet_id(watzlet_index_);
            
            std::string current_hostname;
            if (!hostname_.empty()) {
                current_hostname = hostname_;
            } else {
                char hn[256];
                gethostname(hn, sizeof(hn));
                current_hostname = hn;
            }
            
            std::string grpc_address = ConfigUtils::GetPublicGrpcAddress(current_hostname, rpc_port_);
            std::string web_address = ConfigUtils::GetPublicWebAddress(current_hostname, web_port_);

            req.set_grpc_address(grpc_address);
            req.set_web_address(web_address);
            req.set_task_uuid(task_uuid_);

            bool current_leader = IsLeader();
            req.set_is_leader(current_leader);
            req.set_role(role_ == WatzletConfig::WITNESS ? "WITNESS" : "REPLICA");
            req.set_build_version(kBuildVersion);
            
            // Always report to Watzmann so followers also appear in status UI and lookup responses
            RegisterWatzletResponse resp;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
            auto status = watzmann_stub_->RegisterWatzlet(&context, req, &resp);
            
            if (status.ok() && resp.status().code() == Status::OK) {
                success = true;
                last_leader_state_ = current_leader;
                retry_delay_ms = 100;
                VLOG(1) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " successfully registered";

                // Log cache statistics if interval passed
                if (row_cache_ && cache_config_.stats_log_interval_min() > 0) {
                    auto now = std::chrono::steady_clock::now();
                    if (now - last_cache_stats_log_ >= std::chrono::minutes(cache_config_.stats_log_interval_min())) {
                        LOG(INFO) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " Row Cache Stats: "
                                  << "Hit Rate: " << row_cache_->hit_rate() * 100.0 << "%, "
                                  << "Byte Hit Rate: " << row_cache_->byte_hit_rate() * 100.0 << "%, "
                                  << "Items: " << row_cache_->number_of_items() << ", "
                                  << "Bytes: " << row_cache_->constraint_policy().memory();
                        last_cache_stats_log_ = now;
                    }
                }

                // Update Prometheus metrics
                if (row_cache_ && registry_) {
                    if (cache_hit_rate_gauge_) cache_hit_rate_gauge_->Set(row_cache_->hit_rate());
                    if (cache_byte_hit_rate_gauge_) cache_byte_hit_rate_gauge_->Set(row_cache_->byte_hit_rate());
                    if (cache_items_gauge_) cache_items_gauge_->Set(static_cast<double>(row_cache_->number_of_items()));
                }
            } else {
                std::string error_msg = status.ok() ? resp.status().message() : status.error_message();
                // Handle NOT_LEADER as a silent retryable event
                if ((status.ok() && resp.status().code() == Status::NOT_LEADER) || 
                    status.error_code() == grpc::StatusCode::FAILED_PRECONDITION ||
                    status.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
                    VLOG(1) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ 
                            << " registration failed: Watzmann not ready or not leader. Will retry.";
                    
                    // If UNIMPLEMENTED, maybe we are hitting a node that just started or is old.
                    // Recreating the stub might help if it was a DNS propagation issue.
                    if (status.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
                        CreateWatzmannStub();
                    }

                    if (!resp.leader_hint().empty()) {
                        // Redirect to hinted leader endpoint for faster convergence
                        if (watzmann_target_ == resp.leader_hint()) {
                            // Already targeting this hint
                        } else {
                            LOG(INFO) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_
                                      << " redirecting Watzmann target to leader hint: " << resp.leader_hint();
                            watzmann_target_ = resp.leader_hint();
                            grpc::ChannelArguments args;
                            args.SetLoadBalancingPolicyName("pick_first");
                            args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
                            args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
                            args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
                            args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
                            args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 5000);
                            auto channel = grpc::CreateCustomChannel(resp.leader_hint(), grpc::InsecureChannelCredentials(), args);
                            watzmann_stub_ = Watzmann::NewStub(channel);
                        }
                    }
                } else {
                    LOG(WARNING) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ 
                                 << " failed to report to Watzmann: " << error_msg 
                                 << " (gRPC: " << status.error_code() << ")";
                    
                    // If connection error, try to re-resolve Watzmann endpoints
                    if (status.error_code() == grpc::StatusCode::UNAVAILABLE ||
                        status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED) {
                        LOG(INFO) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_
                                  << " connection issue detected, re-creating Watzmann stub.";
                        CreateWatzmannStub();
                    }
                }
            }
        }

        {
            std::unique_lock lock(report_mutex_);
            auto wait_duration = success ? std::chrono::seconds(heartbeat_interval_sec_) : std::chrono::milliseconds(retry_delay_ms);
            report_cv_.wait_for(lock, wait_duration, [this]() {
                return stop_reporting_.load() || report_immediately_.load();
            });
            report_immediately_.store(false);
        }

        if (stop_reporting_.load()) break;

        if (!success) {
            constexpr int max_retry_delay_ms = 5000;
            retry_delay_ms = std::min(max_retry_delay_ms, retry_delay_ms * 2);
        }
    }
}

void WatzletServiceImpl::AddActiveReactor(void* reactor) {
    std::lock_guard<std::mutex> lock(reactor_mutex_);
    active_reactors_[reactor] = true;
}

void WatzletServiceImpl::RemoveActiveReactor(void* reactor) {
    {
        std::lock_guard<std::mutex> lock(reactor_mutex_);
        active_reactors_.erase(reactor);
    }
    reactor_cv_.notify_all();
}

void WatzletServiceImpl::WaitForActiveReactors() {
    std::unique_lock<std::mutex> lock(reactor_mutex_);
    if (!reactor_cv_.wait_for(lock, std::chrono::seconds(5), [this] { return active_reactors_.empty(); })) {
        LOG(WARNING) << "Watzlet S" << shard_id_ << ":W" << watzlet_index_ << " timed out waiting for active reactors during shutdown. " << active_reactors_.size() << " remaining.";
    }
}

Watzmann::StubInterface* WatzletServiceImpl::GetWatzmannStub() {
    std::lock_guard<std::mutex> lock(watzmann_mutex_);
    if (!watzmann_stub_) {
        CreateWatzmannStub();
    }
    return watzmann_stub_.get();
}

} // namespace watzdb
