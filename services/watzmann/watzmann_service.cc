#include "watzmann_service.h"
#include "services/common/monitoring/metrics.h"
#include <google/protobuf/text_format.h>
#include "absl/log/log.h"
#include <chrono>
#include <thread>

namespace watzdb {
    WatzmannServiceImpl::WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards)
        : prefix_len_(prefix_len), num_shards_(num_shards) {
        cleanup_thread_ = std::thread([this]() {
            while (!stop_cleanup_.load()) {
                std::unique_lock lock(cleanup_mutex_);
                if (cleanup_cv_.wait_for(lock, std::chrono::minutes(1), [this]() { return stop_cleanup_.load(); })) {
                    break;
                }
                CleanupStaleRegistrations();
            }
        });
    }

    WatzmannServiceImpl::~WatzmannServiceImpl() {
        stop_cleanup_.store(true);
        cleanup_cv_.notify_all();
        if (cleanup_thread_.joinable()) {
            cleanup_thread_.join();
        }
    }

    void WatzmannServiceImpl::CleanupStaleRegistrations() {
        std::lock_guard lock(mutex_);
        auto now = std::chrono::system_clock::now();
        auto timeout = std::chrono::minutes(10);

        for (auto it = watzlets_.begin(); it != watzlets_.end();) {
            if (now - it->second.last_seen > timeout) {
                LOG(INFO) << "Watzmann: Removing timed out Watzlet " << it->first << " (UUID: " << it->second.uuid <<
 ")";
                if (it->second.is_leader) {
                    leaders_.erase(it->second.shard_id);
                }
                it = watzlets_.erase(it);
            } else {
                ++it;
            }
        }

        for (auto it = watzups_.begin(); it != watzups_.end();) {
            if (now - it->second.last_seen > timeout) {
                LOG(INFO) << "Watzmann: Removing timed out Watzup ID " << it->first << " (UUID: " << it->second.uuid <<
 ")";
                it = watzups_.erase(it);
            } else {
                ++it;
            }
        }
    }

    void WatzmannServiceImpl::RecordMetrics(const std::string& method, const std::string& status, double latency_ms) {
        Metrics::Get().RecordRpc("Watzmann", method, status, latency_ms);
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::RegisterWatzlet(grpc::CallbackServerContext* context,
                                                                   const RegisterWatzletRequest* request,
                                                                   RegisterWatzletResponse* response) {
        auto start = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzmann: RegisterWatzlet request for shard " << request->shard_id() << " from "
                  << request->grpc_address() << " (leader=" << request->is_leader() << ")";

        grpc::Status grpc_status = grpc::Status::OK;
        try {
            if (!raft_node_) {
                // Fallback for tests or local mode: apply directly
                ApplyRegister(*request);
                response->mutable_status()->set_code(Status::OK);
            } else {
                RaftAppLogEntry entry;
                entry.set_type(RaftAppLogEntry::REGISTER_WATZLET);
                entry.mutable_register_watzlet_request()->CopyFrom(*request);

                auto status = raft_node_->SendEntry(entry);
                switch (status.code()) {
                case absl::StatusCode::kOk:
                    {
                        LOG(INFO) << "Watzmann: RegisterWatzlet successful for " << request->grpc_address();
                        response->mutable_status()->set_code(Status::OK);
                    }
                    break;
                case absl::StatusCode::kFailedPrecondition:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for RegisterWatzlet: " << status.message();
                        response->mutable_status()->set_code(Status::NOT_LEADER);
                        response->mutable_status()->set_message(status.message());
                        auto hint = SystemInfo::Get().GetRaftLeader();
                        if (!hint.empty())
                            response->set_leader_hint(hint);
                    }
                    break;
                default:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for RegisterWatzlet: " << status.message();
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message(std::string(status.message()));
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Watzmann: Exception in RegisterWatzlet: " << e.what();
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, e.what());
        } catch (...) {
            LOG(ERROR) << "Watzmann: Unknown exception in RegisterWatzlet";
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, "Unknown exception");
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
        RecordMetrics("RegisterWatzlet", response->status().code() == Status::OK ? "OK" : "Error", latency_ms);

        // Map application status to gRPC status if no exception-derived status was set
        if (grpc_status.ok()) {
            switch (response->status().code()) {
            case Status::OK:
                grpc_status = grpc::Status::OK;
                break;
            case Status::NOT_FOUND:
                grpc_status = grpc::Status(grpc::StatusCode::NOT_FOUND, response->status().message());
                break;
            case Status::WRONG_SHARD:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            case Status::NOT_LEADER:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            case Status::INTERNAL_ERROR:
                grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
                break;
            case Status::LEADER_REDIRECT:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            default:
                grpc_status = grpc::Status(grpc::StatusCode::UNKNOWN, response->status().message());
                break;
            }
        }

        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc_status);
        return reactor;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::UnregisterWatzlet(grpc::CallbackServerContext* context,
                                                                     const UnregisterWatzletRequest* request,
                                                                     UnregisterWatzletResponse* response) {
        auto start = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzmann: UnregisterWatzlet request for shard " << request->shard_id() << " from "
                  << request->grpc_address();

        grpc::Status grpc_status = grpc::Status::OK;
        try {
            if (!raft_node_) {
                ApplyUnregister(*request);
                response->mutable_status()->set_code(Status::OK);
            } else {
                RaftAppLogEntry entry;
                entry.set_type(RaftAppLogEntry::UNREGISTER_WATZLET);
                entry.mutable_unregister_watzlet_request()->CopyFrom(*request);

                auto status = raft_node_->SendEntry(entry);
                switch (status.code()) {
                case absl::StatusCode::kOk:
                    {
                        LOG(INFO) << "Watzmann: UnregisterWatzlet successful for " << request->grpc_address();
                        response->mutable_status()->set_code(Status::OK);
                    }
                    break;
                case absl::StatusCode::kFailedPrecondition:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for UnregisterWatzlet: " << status.message();
                        response->mutable_status()->set_code(Status::NOT_LEADER);
                        response->mutable_status()->set_message(status.message());
                        auto hint = SystemInfo::Get().GetRaftLeader();
                        if (!hint.empty())
                            response->mutable_status()->set_leader_hint(hint);
                    }
                    break;
                default:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for UnregisterWatzlet: " << status.message();
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message(std::string(status.message()));
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Watzmann: Exception in UnregisterWatzlet: " << e.what();
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, e.what());
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
        RecordMetrics("UnregisterWatzlet", response->status().code() == Status::OK ? "OK" : "Error", latency_ms);

        if (grpc_status.ok()) {
            switch (response->status().code()) {
            case Status::OK: grpc_status = grpc::Status::OK;
                break;
            case Status::NOT_LEADER: grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                                                                response->status().message());
                break;
            default: grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
                break;
            }
        }

        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc_status);
        return reactor;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::RegisterWatzup(grpc::CallbackServerContext* context,
                                                                  const RegisterWatzupRequest* request,
                                                                  RegisterWatzupResponse* response) {
        auto start = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzmann: RegisterWatzup request from " << request->grpc_address();

        grpc::Status grpc_status = grpc::Status::OK;
        try {
            if (!raft_node_) {
                ApplyRegisterWatzup(*request);
                response->mutable_status()->set_code(Status::OK);
            } else {
                RaftAppLogEntry entry;
                entry.set_type(RaftAppLogEntry::REGISTER_WATZUP);
                entry.mutable_register_watzup_request()->CopyFrom(*request);

                auto status = raft_node_->SendEntry(entry);
                switch (status.code()) {
                case absl::StatusCode::kOk:
                    {
                        LOG(INFO) << "Watzmann: RegisterWatzup successful for " << request->grpc_address();
                        response->mutable_status()->set_code(Status::OK);
                    }
                    break;
                case absl::StatusCode::kFailedPrecondition:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for RegisterWatzup: " << status.message();
                        response->mutable_status()->set_code(Status::NOT_LEADER);
                        response->mutable_status()->set_message(status.message());
                        auto hint = SystemInfo::Get().GetRaftLeader();
                        if (!hint.empty())
                            response->set_leader_hint(hint);
                    }
                    break;
                default:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for RegisterWatzup: " << status.message();
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message(status.message());
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Watzmann: Exception in RegisterWatzup: " << e.what();
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, e.what());
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

        RecordMetrics("RegisterWatzup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms);

        // Map application status to gRPC status if no exception-derived status was set
        if (grpc_status.ok()) {
            switch (response->status().code()) {
            case Status::OK:
                grpc_status = grpc::Status::OK;
                break;
            case Status::NOT_FOUND:
                grpc_status = grpc::Status(grpc::StatusCode::NOT_FOUND, response->status().message());
                break;
            case Status::WRONG_SHARD:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            case Status::NOT_LEADER:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            case Status::INTERNAL_ERROR:
                grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
                break;
            case Status::LEADER_REDIRECT:
                grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
                break;
            default:
                grpc_status = grpc::Status(grpc::StatusCode::UNKNOWN, response->status().message());
                break;
            }
        }

        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc_status);
        return reactor;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::UnregisterWatzup(grpc::CallbackServerContext* context,
                                                                    const UnregisterWatzupRequest* request,
                                                                    UnregisterWatzupResponse* response) {
        auto start = std::chrono::steady_clock::now();
        LOG(INFO) << "Watzmann: UnregisterWatzup request for ID " << request->watzup_id() << " from "
                  << request->grpc_address();

        grpc::Status grpc_status = grpc::Status::OK;
        try {
            if (!raft_node_) {
                ApplyUnregisterWatzup(*request);
                response->mutable_status()->set_code(Status::OK);
            } else {
                RaftAppLogEntry entry;
                entry.set_type(RaftAppLogEntry::UNREGISTER_WATZUP);
                entry.mutable_unregister_watzup_request()->CopyFrom(*request);

                auto status = raft_node_->SendEntry(entry);
                switch (status.code()) {
                    case absl::StatusCode::kOk:
                    {
                        LOG(INFO) << "Watzmann: UnregisterWatzup successful for " << request->grpc_address();
                        response->mutable_status()->set_code(Status::OK);
                    }
                    break;
                    case absl::StatusCode::kFailedPrecondition:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for UnregisterWatzup: " << status.message();
                        response->mutable_status()->set_code(Status::NOT_LEADER);
                        response->mutable_status()->set_message(status.message());
                        auto hint = SystemInfo::Get().GetRaftLeader();
                        if (!hint.empty())
                            response->mutable_status()->set_leader_hint(hint);
                    }
                    break;
                    default:
                    {
                        LOG(ERROR) << "Watzmann: Raft error for UnregisterWatzup: " << status.message();
                        response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                        response->mutable_status()->set_message(status.message());
                    }
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Watzmann: Exception in UnregisterWatzup: " << e.what();
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, e.what());
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
        RecordMetrics("UnregisterWatzup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms);

        if (grpc_status.ok()) {
            switch (response->status().code()) {
            case Status::OK: grpc_status = grpc::Status::OK;
                break;
            case Status::NOT_LEADER: grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                                                                response->status().message());
                break;
            default: grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
                break;
            }
        }

        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc_status);
        return reactor;
    }

    void WatzmannServiceImpl::ApplyRegister(const RegisterWatzletRequest& request) {
        LOG(INFO) << "Watzmann: Applying RegisterWatzlet for " << request.grpc_address()
              << " (shard " << request.shard_id() << ", watzlet " << request.watzlet_id()
              << ", leader=" << request.is_leader() << ", role=" << request.role()
              << ", UUID=" << request.task_uuid() << ")";
        std::lock_guard lock(mutex_);

        // Check if there's already a registration for this specific shard/watzlet_id combination
        // and if it's from a different address OR different UUID.
        std::string key_to_remove = "";
        for (const auto& [addr, info] : watzlets_) {
            if (info.shard_id == request.shard_id() && info.watzlet_index == request.watzlet_id()) {
                if (addr != request.grpc_address() || info.uuid != request.task_uuid()) {
                    LOG(INFO) << "Watzmann: Overwriting stale registration for shard " << request.shard_id()
                          << " watzlet " << request.watzlet_id() << " (old: " << addr << " UUID=" << info.uuid
                          << ", new: " << request.grpc_address() << " UUID=" << request.task_uuid() << ")";
                    key_to_remove = addr;
                }
                break;
            }
        }
        if (!key_to_remove.empty()) {
            watzlets_.erase(key_to_remove);
        }

        WatzletInfo& info = watzlets_[request.grpc_address()];
        info.shard_id = request.shard_id();
        info.watzlet_index = request.watzlet_id();
        info.grpc_address = request.grpc_address();
        info.web_address = request.web_address();
        info.last_seen = std::chrono::system_clock::now();
        info.is_leader = request.is_leader();
        info.role = request.role();
        info.uuid = request.task_uuid();
        info.build_version = request.build_version();

        if (info.is_leader) {
            auto it = leaders_.find(info.shard_id);
            if (it != leaders_.end()) {
                // Tie-break: if there's already a leader, only overwrite if the new one has a more recent last_seen.
                // This prevents older registration reports (from a node that just lost leadership) from
                // overwriting the true current leader in the UI.
                auto old_info_it = watzlets_.find(it->second);
                if (old_info_it != watzlets_.end()) {
                    if (info.last_seen > old_info_it->second.last_seen) {
                        leaders_[info.shard_id] = info.grpc_address;
                    }
                } else {
                    leaders_[info.shard_id] = info.grpc_address;
                }
            } else {
                leaders_[info.shard_id] = info.grpc_address;
            }
        } else {
            // follower registration implicitly tracked in watzlets_
        }
    }

    void WatzmannServiceImpl::ApplyUnregister(const UnregisterWatzletRequest& request) {
        LOG(INFO) << "Watzmann: Applying UnregisterWatzlet for " << request.grpc_address()
              << " (shard " << request.shard_id() << ", watzlet " << request.watzlet_id()
              << ", UUID=" << request.task_uuid() << ")";
        std::lock_guard lock(mutex_);
        auto it = watzlets_.find(request.grpc_address());
        if (it != watzlets_.end()) {
            if (it->second.shard_id == request.shard_id() && it->second.watzlet_index == request.watzlet_id() && it->
                second.uuid == request.task_uuid()) {
                if (it->second.is_leader) {
                    leaders_.erase(request.shard_id());
                }
                watzlets_.erase(it);
            }
        }
    }

    void WatzmannServiceImpl::ApplyRegisterWatzup(const RegisterWatzupRequest& request) {
        LOG(INFO) << "Watzmann: Applying RegisterWatzup for " << request.grpc_address() << " (id "
                  << request.watzup_id() << ", UUID=" << request.task_uuid() << ")";
        std::lock_guard lock(mutex_);

        std::string id_str = std::to_string(request.watzup_id());
        auto it = watzups_.find(id_str);
        if (it != watzups_.end()) {
            if (it->second.grpc_address != request.grpc_address() || it->second.uuid != request.task_uuid()) {
                LOG(INFO) << "Watzmann: Overwriting stale registration for watzup " << request.watzup_id()
                      << " (old: " << it->second.grpc_address << " UUID=" << it->second.uuid
                      << ", new: " << request.grpc_address() << " UUID=" << request.task_uuid() << ")";
            }
        }

        WatzupInfo& info = watzups_[id_str];
        info.id = request.watzup_id();
        info.grpc_address = request.grpc_address();
        info.web_address = request.web_address();
        info.uuid = request.task_uuid();
        info.build_version = request.build_version();
        info.last_seen = std::chrono::system_clock::now();
    }

    void WatzmannServiceImpl::ApplyUnregisterWatzup(const UnregisterWatzupRequest& request) {
        LOG(INFO) << "Watzmann: Applying UnregisterWatzup for " << request.grpc_address() << " (id "
                  << request.watzup_id() << ", UUID=" << request.task_uuid() << ")";
        std::lock_guard lock(mutex_);
        std::string id_str = std::to_string(request.watzup_id());
        auto it = watzups_.find(id_str);
        if (it != watzups_.end()) {
            if (it->second.grpc_address == request.grpc_address() && it->second.uuid == request.task_uuid()) {
                watzups_.erase(it);
            }
        }
    }

    bool WatzmannServiceImpl::IsLeader() {
        if (is_leader_for_tests_) return true;
        return !raft_node_ || raft_node_->IsLeaderInQuorum();
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::Lookup(grpc::CallbackServerContext* context,
                                                          const LookupRequest* request, LookupResponse* response) {
        auto start = std::chrono::steady_clock::now();

        std::string table_prefix = request->column_family().empty() ? "" : request->column_family() + ":";
        std::string prefix_base = table_prefix + request->key();
        std::string prefix;
        if (prefix_base.size() < (size_t)prefix_len_) {
            prefix = prefix_base;
        } else {
            prefix = prefix_base.substr(0, prefix_len_);
        }
        size_t hash = std::hash<std::string>{}(prefix);
        if (num_shards_ <= 0) {
            LOG(ERROR) << "Watzmann: num_shards_ is " << num_shards_ << ", cannot perform Lookup";
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Server configuration error: 0 shards");
            auto* reactor = context->DefaultReactor();
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }
        int32_t shard_id = (int32_t)(hash % num_shards_);

        LOG(INFO) << "Watzmann: Lookup for key " << request->key() << " in column family " << request->column_family() << " (prefix=" << prefix << ", hash=" << hash << ", shard=" << shard_id << ")";
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = leaders_.find(shard_id);
        response->set_shard_id(shard_id);

        // Always add followers for this shard if they exist, but skip witnesses
        bool found_any = false;
        for (const auto& [addr, info] : watzlets_) {
            if (info.shard_id == shard_id) {
                found_any = true;
                if (!info.is_leader && info.role != "WITNESS") {
                    response->add_follower_addresses(info.grpc_address);
                }
            }
        }

        if (it != leaders_.end()) {
            LOG(INFO) << "Watzmann: Found leader for shard " << shard_id << " at " << it->second;
            response->set_leader_address(it->second);
            response->mutable_status()->set_code(Status::OK);
        } else {
            response->mutable_status()->set_code(Status::NOT_FOUND);
            if (found_any) {
                response->mutable_status()->set_message("No leader for shard, but followers are present");
            } else {
                response->mutable_status()->set_message("No watzlets found for shard");
            }
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

        RecordMetrics("Lookup", response->status().code() == Status::OK ? "OK" : "Error", latency_ms);

        auto* reactor = context->DefaultReactor();
        grpc::Status grpc_status = grpc::Status::OK;
        switch (response->status().code()) {
        case Status::OK:
            grpc_status = grpc::Status::OK;
            break;
        case Status::NOT_FOUND:
            grpc_status = grpc::Status(grpc::StatusCode::NOT_FOUND, response->status().message());
            break;
        case Status::WRONG_SHARD:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        case Status::NOT_LEADER:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        case Status::INTERNAL_ERROR:
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
            break;
        case Status::LEADER_REDIRECT:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        default:
            grpc_status = grpc::Status(grpc::StatusCode::UNKNOWN, response->status().message());
            break;
        }
        reactor->Finish(grpc_status);
        return reactor;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::LookupBatch(grpc::CallbackServerContext* context,
                                                               const LookupBatchRequest* request,
                                                               LookupBatchResponse* response) {
        auto start = std::chrono::steady_clock::now();

        std::lock_guard lock(mutex_);
        response->mutable_status()->set_code(Status::OK);

        std::map<int32_t, int32_t> shard_id_to_index;

        std::string table_prefix = request->column_family().empty() ? "" : request->column_family() + ":";
        for (const auto& key : request->keys()) {
            std::string prefix_base = table_prefix + key;
            std::string prefix;
            if (prefix_base.size() < (size_t)prefix_len_) {
                prefix = prefix_base;
            } else {
                prefix = prefix_base.substr(0, prefix_len_);
            }
            size_t hash = std::hash<std::string>{}(prefix);
            int32_t shard_id = (num_shards_ > 0) ? (int32_t)(hash % num_shards_) : 0;

            response->add_key_shard_ids(shard_id);

            if (shard_id_to_index.find(shard_id) == shard_id_to_index.end()) {
                int32_t idx = response->shard_infos_size();
                shard_id_to_index[shard_id] = idx;
                auto* info = response->add_shard_infos();
                info->set_shard_id(shard_id);

                auto it = leaders_.find(shard_id);
                if (it != leaders_.end()) {
                    info->set_leader_address(it->second);
                }

                for (const auto& [addr, winfo] : watzlets_) {
                    if (winfo.shard_id == shard_id && !winfo.is_leader && winfo.role != "WITNESS") {
                        info->add_follower_addresses(winfo.grpc_address);
                    }
                }
            }
        }

        auto end = std::chrono::steady_clock::now();
        double latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
        RecordMetrics("LookupBatch", "OK", latency_ms);

        auto* reactor = context->DefaultReactor();
        grpc::Status grpc_status = grpc::Status::OK;
        switch (response->status().code()) {
        case Status::OK:
            grpc_status = grpc::Status::OK;
            break;
        case Status::NOT_FOUND:
            grpc_status = grpc::Status(grpc::StatusCode::NOT_FOUND, response->status().message());
            break;
        case Status::WRONG_SHARD:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        case Status::NOT_LEADER:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        case Status::INTERNAL_ERROR:
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
            break;
        case Status::LEADER_REDIRECT:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        default:
            grpc_status = grpc::Status(grpc::StatusCode::UNKNOWN, response->status().message());
            break;
        }
        reactor->Finish(grpc_status);
        return reactor;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::ListWatzlets(grpc::CallbackServerContext* context,
                                                                const ListWatzletsRequest* request,
                                                                ListWatzletsResponse* response) {
        std::lock_guard<std::mutex> lock(mutex_);
        response->mutable_status()->set_code(Status::OK);
        for (const auto& [addr, info] : watzlets_) {
            auto* t = response->add_watzlets();
            t->set_grpc_address(info.grpc_address);
            t->set_shard_id(info.shard_id);
            t->set_watzlet_index(info.watzlet_index);
            t->set_is_leader(info.is_leader);
            t->set_uuid(info.uuid);
        }
        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc::Status::OK);
        return reactor;
    }
    std::map<std::string, WatzletInfo> WatzmannServiceImpl::GetWatzlets() {
        std::lock_guard<std::mutex> lock(mutex_);
        return watzlets_;
    }

    std::map<std::string, WatzupInfo> WatzmannServiceImpl::GetWatzups() {
        std::lock_guard<std::mutex> lock(mutex_);
        return watzups_;
    }

    grpc::ServerUnaryReactor* WatzmannServiceImpl::JoinCluster(grpc::CallbackServerContext* context,
                                                               const WatzmannJoinClusterRequest* request,
                                                               WatzmannJoinClusterResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!raft_node_) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("RAFT not enabled");
            reactor->Finish(grpc::Status::OK);
            return reactor;
        }

        // Check idempotency first before trying to acquire join lock
        try {
            auto status = raft_node_->JoinCluster(request->server_id(), request->endpoint());
            if (status.ok()) {
                response->mutable_status()->set_code(Status::OK);
                reactor->Finish(grpc::Status::OK);
                return reactor;
            } else if (status.code() != absl::StatusCode::kUnavailable) {
                // If it's not a transient failure (like "in progress"), return immediately.
                // NOT_LEADER is handled below.
                if (status.code() == absl::StatusCode::kFailedPrecondition) {
                    response->mutable_status()->set_code(Status::NOT_LEADER);
                    auto hint = SystemInfo::Get().GetRaftLeader();
                    if (!hint.empty())
                        response->mutable_status()->set_leader_hint(hint);
                } else {
                    response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                }
                response->mutable_status()->set_message(std::string(status.message()));
                reactor->Finish(grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message()));
                return reactor;
            }
        } catch (...) {
        }

        // Serialize join requests to avoid parallel add_srv calls.
        std::unique_lock lock(join_mutex_, std::try_to_lock);
        if (!lock.owns_lock() || join_in_progress_.load()) {
            response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            response->mutable_status()->set_message("Another JoinCluster request is already in progress");
            reactor->Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE, response->status().message()));
            return reactor;
        }

        join_in_progress_.store(true);
        LOG(INFO) << "Watzmann: Adding server " << request->server_id() << " with endpoint " << request->endpoint();
        auto status = raft_node_->JoinCluster(request->server_id(), request->endpoint());
        join_in_progress_.store(false);

        if (status.ok()) {
            response->mutable_status()->set_code(Status::OK);
            LOG(INFO) << "Watzmann: Server " << request->server_id() << " successfully added to cluster";
        } else {
            LOG(ERROR) << "Watzmann: RAFT error " << status.message() << " for JoinCluster";
            if (status.code() == absl::StatusCode::kFailedPrecondition) {
                response->mutable_status()->set_code(Status::NOT_LEADER);
                auto hint = SystemInfo::Get().GetRaftLeader();
                if (!hint.empty())
                    response->mutable_status()->set_leader_hint(hint);
            } else if (status.code() == absl::StatusCode::kUnavailable) {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
                response->mutable_status()->set_message("RAFT busy (previous add_srv in progress)");
            } else {
                response->mutable_status()->set_code(Status::INTERNAL_ERROR);
            }
            response->mutable_status()->set_message(std::string(status.message()));
        }

        grpc::Status grpc_status = grpc::Status::OK;
        switch (response->status().code()) {
        case Status::OK:
            grpc_status = grpc::Status::OK;
            break;
        case Status::NOT_LEADER:
            grpc_status = grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, response->status().message());
            break;
        default:
            grpc_status = grpc::Status(grpc::StatusCode::INTERNAL, response->status().message());
            break;
        }
        reactor->Finish(grpc_status);
        return reactor;
    }

    std::string WatzmannServiceImpl::ExportSnapshot() {
        std::lock_guard lock(mutex_);
        WatzmannSnapshot snap;
        for (const auto& [addr, info] : watzlets_) {
            auto* w = snap.add_watzlets();
            w->set_shard_id(info.shard_id);
            w->set_watzlet_id(info.watzlet_index);
            w->set_grpc_address(info.grpc_address);
            w->set_web_address(info.web_address);
            w->set_num_keys(info.num_keys);
            w->set_data_size(info.data_size);
            w->set_is_leader(info.is_leader);
            w->set_role(info.role);
            w->set_task_uuid(info.uuid);
            w->set_build_version(info.build_version);
        }
        for (const auto& [id_str, info] : watzups_) {
            auto* u = snap.add_watzups();
            u->set_id(info.id);
            u->set_grpc_address(info.grpc_address);
            u->set_web_address(info.web_address);
            u->set_task_uuid(info.uuid);
            u->set_build_version(info.build_version);
        }
        for (const auto& [shard, addr2] : leaders_) {
            auto* l = snap.add_leaders();
            l->set_shard_id(shard);
            l->set_leader_address(addr2);
        }
        return snap.SerializeAsString();
    }

    void WatzmannServiceImpl::ImportSnapshot(const std::string& data) {
        std::lock_guard lock(mutex_);
        WatzmannSnapshot snap;
        if (!snap.ParseFromString(data)) {
            // Ignore invalid snapshot payloads
            return;
        }
        std::map<std::string, WatzletInfo> new_watzlets;
        std::map<std::string, WatzupInfo> new_watzups;
        std::map<int32_t, std::string> new_leaders;

        for (const auto& w : snap.watzlets()) {
            WatzletInfo info;
            info.shard_id = w.shard_id();
            info.watzlet_index = w.watzlet_id();
            info.grpc_address = w.grpc_address();
            info.web_address = w.web_address();
            info.num_keys = w.num_keys();
            info.data_size = w.data_size();
            info.is_leader = w.is_leader();
            info.role = w.role();
            info.uuid = w.task_uuid();
            info.build_version = w.build_version();
            info.last_seen = std::chrono::system_clock::now();
            new_watzlets[info.grpc_address] = info;
        }
        for (const auto& u : snap.watzups()) {
            WatzupInfo info;
            info.id = u.id();
            info.grpc_address = u.grpc_address();
            info.web_address = u.web_address();
            info.uuid = u.task_uuid();
            info.build_version = u.build_version();
            info.last_seen = std::chrono::system_clock::now();
            new_watzups[std::to_string(info.id)] = info;
        }
        for (const auto& l : snap.leaders()) {
            new_leaders[l.shard_id()] = l.leader_address();
        }

        watzlets_.swap(new_watzlets);
        watzups_.swap(new_watzups);
        leaders_.swap(new_leaders);
    }
} // namespace watzdb
