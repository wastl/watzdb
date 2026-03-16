#include "raft_node.h"
#include "state_machine.h"
#include "distributed_lock.h"
#include <random>
#include "services/common/system_info.h"
#include "absl_nuraft_logger.h"
#include "absl/log/log.h"
#include "grpc_transport.h"
#include <fstream>
#include <filesystem>
#include <iostream>

namespace watzdb::raft {
    class StateMachineProxy : public StateMachine {
    public:
        using StateMachine::StateMachine;

        StateMachineProxy(RaftNode* node, std::shared_ptr<prometheus::Registry> reg, const std::string& name)
            : StateMachine(reg, name), node_(node) {}

        nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
            RaftAppLogEntry entry;
            if (data.size() == 0)
                return nullptr;
            // Parse application entry payload. Prefer exact size, but tolerate a legacy
            // trailing null terminator if present (older code appended one byte 0).
            bool parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size()));
            if (!parsed && data.size() > 0 && data.data()[data.size() - 1] == 0) {
                parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size() - 1));
            }
            if (!parsed) {
                // Non-application entries may reach here with non-zero payload sizes; ignore gracefully.
                LOG(WARNING) << "Ignoring non-application Raft log at index " << log_idx << " (parse failed)";
                return nullptr;
            }

            auto status = node_->ApplyEntry(entry);
            if (!status.ok()) {
                LOG(ERROR) << "ApplyEntry failed at index " << log_idx << ": " << status.message();
            }

            last_committed_idx_ = log_idx;
            apply_cv_.notify_all();
            return nullptr;
        }

        // Snapshot plumbing: keep snapshot bytes in memory for send/receive.
        void RestoreSnapshotMeta(nuraft::ptr<nuraft::snapshot> snap) {
            std::lock_guard lk(snapshot_mu_);
            last_snapshot_ = snap;
            last_committed_idx_ = snap->get_last_log_idx();
        }

        void save_snapshot_data(nuraft::snapshot& /*s*/, const nuraft::ulong offset, nuraft::buffer& data) override {
            // Receiving snapshot chunks from leader when syncing
            std::lock_guard lk(snapshot_mu_);
            if (offset == 0) snapshot_bytes_.clear();
            const size_t n = data.size();
            snapshot_bytes_.insert(snapshot_bytes_.end(), data.data_begin(), data.data_begin() + n);
        }

        int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override {
            // Sending our snapshot bytes to a follower.
            std::lock_guard lk(snapshot_mu_);
            if (offset >= snapshot_bytes_.size()) return 0;
            size_t remain = snapshot_bytes_.size() - static_cast<size_t>(offset);
            size_t to_copy = std::min(static_cast<size_t>(data.size()), remain);
            std::memcpy(data.data_begin(), snapshot_bytes_.data() + offset, to_copy);
            // Reset position to 0 so NuRaft serializes from the beginning of the buffer.
            // (snapshot_sync_req::serialize uses data_->size() - data_->pos() for length)
            data.pos(0);
            return static_cast<int>(to_copy);
        }

        bool apply_snapshot(nuraft::snapshot& s) override {
            // Update local last snapshot meta
            {
                std::lock_guard lk(snapshot_mu_);
                auto buf = s.serialize();
                last_snapshot_ = nuraft::snapshot::deserialize(*buf);
                last_committed_idx_ = s.get_last_log_idx();
            }

            // Apply received snapshot to application state.
            std::string bytes;
            {
                std::lock_guard lk(snapshot_mu_);
                bytes.assign(reinterpret_cast<const char*>(snapshot_bytes_.data()), snapshot_bytes_.size());
            }
            auto st = node_->ApplySnapshot(bytes, s.get_last_log_idx(), s.get_last_log_term());
            if (st.ok()) {
                return true;
            }
            LOG(ERROR) << "ApplySnapshot failed: " << st.message();
            return false;
        }

        nuraft::ptr<nuraft::snapshot> last_snapshot() override {
            return last_snapshot_;
        }

        void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override {
            // Capture current app state bytes and memorize snapshot meta.
            std::string bytes = node_->SerializeSnapshot();
            {
                std::lock_guard lk(snapshot_mu_);
                snapshot_bytes_.assign(bytes.begin(), bytes.end());
                // Use raw_binary snapshot type so NuRaft calls read_snapshot_data /
                // save_snapshot_data (our implementation) instead of the logical
                // object interface (read_logical_snp_obj) which we do not implement.
                s.set_type(nuraft::snapshot::raw_binary);
                // NuRaft requires size >= 1 for raw_binary snapshots; use a
                // single null byte as a placeholder when there is no app state.
                if (snapshot_bytes_.empty()) snapshot_bytes_.push_back(0);
                // Set the snapshot size so NuRaft knows how many bytes to read
                // via read_snapshot_data when syncing to a new follower.
                s.set_size(snapshot_bytes_.size());
                auto buf = s.serialize();
                last_snapshot_ = nuraft::snapshot::deserialize(*buf);
            }
            // Persist snapshot metadata so we can restore it after restart.
            node_->SaveSnapshotMeta(s);
            if (when_done) {
                nuraft::ptr<std::exception> err;
                bool res = true;
                when_done(res, err);
            }
        }

    private:
        RaftNode* node_;
        std::mutex snapshot_mu_;
        std::vector<uint8_t> snapshot_bytes_;
    };

    RaftNode::RaftNode(const RaftConfig& config)
        : config_(config), srv_id_(config.node_id), endpoint_(config.endpoint), name_(config.log_name),
          registry_(config.registry) {
        // Create the listener eagerly so RegisterRaftWithBuilder() can mark it as
        // external before Initialize() calls listen(), preventing a duplicate server.
        if (config_.enable_listener) {
            size_t colon = endpoint_.find(':');
            int port = (colon != std::string::npos) ? std::stoi(endpoint_.substr(colon + 1)) : 0;
            if (port > 0) {
                listener_ = std::make_shared<GrpcRpcListener>(port);
            } else {
                LOG(ERROR) << "RAFT (" << srv_id_ << "): invalid endpoint '" << endpoint_ << "' (no port parsed); listener will not start";
            }
        }
    }

    void RaftNode::SaveSnapshotMeta(nuraft::snapshot& s) {
        if (config_.log_path.empty()) return;
        std::string meta_path = config_.log_path + ".snapshot";
        nuraft::ptr<nuraft::buffer> buf = s.serialize();
        std::ofstream ofs(meta_path, std::ios::binary | std::ios::trunc);
        if (ofs) {
            ofs.write(reinterpret_cast<const char*>(buf->data_begin()), buf->size());
            ofs.flush();
            LOG(INFO) << "RAFT (" << srv_id_ << "): Saved snapshot meta (last_log_idx="
                      << s.get_last_log_idx() << ", last_log_term=" << s.get_last_log_term() << ")";
        } else {
            LOG(ERROR) << "RAFT (" << srv_id_ << "): Failed to save snapshot meta to " << meta_path;
        }
    }

    nuraft::ptr<nuraft::snapshot> RaftNode::LoadSnapshotMeta() {
        if (config_.log_path.empty()) return nullptr;

        std::string meta_path = config_.log_path + ".snapshot";
        if (!std::filesystem::exists(meta_path)) return nullptr;

        std::ifstream ifs(meta_path, std::ios::binary);
        if (!ifs) return nullptr;

        ifs.seekg(0, std::ios::end);
        size_t size = ifs.tellg();
        ifs.seekg(0, std::ios::beg);
        if (size == 0) return nullptr;

        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size);
        ifs.read(reinterpret_cast<char*>(buf->data_begin()), size);
        if (!ifs) return nullptr;

        auto snap = nuraft::snapshot::deserialize(*buf);
        if (snap) {
            LOG(INFO) << "RAFT (" << srv_id_ << "): Restored snapshot meta (last_log_idx="
                      << snap->get_last_log_idx() << ", last_log_term=" << snap->get_last_log_term() << ")";
        }
        return snap;
    }

    nuraft::ptr<nuraft::state_machine> RaftNode::CreateStateMachine() {
        auto sm = std::make_shared<DistributedLockStateMachine>(registry_, name_);
        lock_sm_ = sm;
        return sm;
    }

    static std::string GenerateRaftOwnerId() {
        static std::mt19937_64 rng(std::random_device{}());
        static std::mutex mu;
        std::lock_guard<std::mutex> lk(mu);
        uint64_t v = rng();
        char buf[32];
        snprintf(buf, sizeof(buf), "%016llx", (unsigned long long)v);
        return std::string(buf);
    }

    DistributedLockStateMachine* RaftNode::GetLockStateMachine() const {
        return lock_sm_.get();
    }

    std::optional<DistributedLockGuard> RaftNode::Lock(
            const std::string& resource_name,
            std::chrono::milliseconds timeout) {
        auto* lsm = GetLockStateMachine();
        if (!lsm) return std::nullopt;
        const std::string owner_id = GenerateRaftOwnerId();
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            RaftAppLogEntry entry;
            entry.set_type(RaftAppLogEntry::LOCK_ACQUIRE);
            auto* req = entry.mutable_lock_request();
            req->set_resource_name(resource_name);
            req->set_owner_id(owner_id);
            auto st = SendEntry(entry);
            if (!st.ok()) {
                LOG(WARNING) << "RaftNode::Lock SendEntry failed: " << st.message();
            }
            auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now());
            if (remaining <= std::chrono::milliseconds(0)) break;
            auto wait_time = std::min(remaining, std::chrono::milliseconds(500));
            bool acquired = lsm->LockState().WaitForLock(resource_name, owner_id, wait_time);
            if (acquired) {
                return DistributedLockGuard(
                    resource_name,
                    [this, owner_id](const std::string& name) {
                        this->UnlockWithOwner(name, owner_id);
                    });
            }
            LOG(INFO) << "RaftNode::Lock resource=" << resource_name << " busy, retrying";
        }
        LOG(WARNING) << "RaftNode::Lock timed out for resource=" << resource_name;
        return std::nullopt;
    }

    void RaftNode::Unlock(const std::string& resource_name) {
        auto* lsm = GetLockStateMachine();
        if (!lsm) return;
        std::string owner_id = lsm->LockState().GetOwner(resource_name);
        if (owner_id.empty()) return;
        UnlockWithOwner(resource_name, owner_id);
    }

    void RaftNode::UnlockWithOwner(const std::string& resource_name,
                                    const std::string& owner_id) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::LOCK_RELEASE);
        auto* req = entry.mutable_lock_request();
        req->set_resource_name(resource_name);
        req->set_owner_id(owner_id);
        auto st = SendEntry(entry);
        if (!st.ok()) {
            LOG(WARNING) << "RaftNode::Unlock SendEntry failed: " << st.message();
        }
    }

    bool RaftNode::IsLocked(const std::string& resource_name) const {
        auto* lsm = GetLockStateMachine();
        if (!lsm) return false;
        return lsm->LockState().IsLocked(resource_name);
    }

    RaftNode::~RaftNode() {
        auto st = Shutdown();
        if (!st.ok()) {
            LOG(ERROR) << "Failed to shutdown RaftNode: " << st.message();
        }
    }

    absl::Status RaftNode::Initialize() {
        if (config_.log_mode == LogMode::DISK) {
            if (config_.log_path.empty()) {
                config_.log_path = "raft_log_" + std::to_string(config_.node_id) + ".bin";
            }
        }

        sm_ = CreateStateMachine();
        // Restore persisted snapshot metadata so NuRaft knows the last snapshot
        // index and does not re-apply already-committed log entries on restart.
        {
            auto snap = LoadSnapshotMeta();
            if (snap) {
                auto* proxy = dynamic_cast<StateMachineProxy*>(sm_.get());
                if (proxy) proxy->RestoreSnapshotMeta(snap);
            }
        }
        smgr_ = nuraft::cs_new<StateManager>(srv_id_, endpoint_, config_.seed_endpoint, config_.log_path);

        if (config_.log_mode == LogMode::DISK) {
            // Ensure a log path exists; if none provided, derive a sane default.
            if (config_.log_path.empty()) {
                config_.log_path = "raft_log_" + std::to_string(config_.node_id) + ".bin";
            }
            // Try to ensure parent directory exists
            try {
                size_t slash = config_.log_path.find_last_of('/');
                if (slash != std::string::npos) {
                    std::string dir = config_.log_path.substr(0, slash);
                    if (!dir.empty()) {
                        std::error_code ec;
                        std::filesystem::create_directories(dir, ec);
                    }
                }
            } catch (...) {}
            SystemInfo::Get().SetRaftLogPath(config_.log_path);
        } else {
            SystemInfo::Get().SetRaftLogPath("in-memory (NuRaft)");
        }

        nuraft::raft_params params;
        params.heart_beat_interval_ = config_.heartbeat_interval_ms;
        params.election_timeout_lower_bound_ = config_.election_timeout_lower_ms;
        params.election_timeout_upper_bound_ = config_.election_timeout_upper_ms;
        params.snapshot_distance_ = config_.snapshot_threshold;
        // Keep only a small window of log entries beyond the last snapshot.
        // NuRaft default is 100000 which causes unbounded log growth.
        // We keep 2x the snapshot threshold as a safety margin unless overridden.
        params.reserved_log_items_ = (config_.reserved_log_items > 0)
            ? static_cast<nuraft::ulong>(config_.reserved_log_items)
            : static_cast<nuraft::ulong>(config_.snapshot_threshold) * 2;
        params.auto_forwarding_ = config_.auto_forwarding;
        params.return_method_ = nuraft::raft_params::async_handler;

        // Ensure reasonable defaults for tests to avoid crashes during node addition.
        // NuRaft can be sensitive to very short timeouts when adding nodes.
        if (params.election_timeout_lower_bound_ < 100 && params.election_timeout_lower_bound_ > 0) {
             params.election_timeout_lower_bound_ = 100;
        }
        if (params.election_timeout_upper_bound_ < 200 && params.election_timeout_upper_bound_ > 0) {
             params.election_timeout_upper_bound_ = 200;
        }
        if (params.heart_beat_interval_ == 0 || (params.heart_beat_interval_ > params.election_timeout_lower_bound_ / 2 && params.election_timeout_lower_bound_ > 0)) {
            params.heart_beat_interval_ = params.election_timeout_lower_bound_ / 2;
        }

        nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>(4);

        logger_ptr_ = std::dynamic_pointer_cast<nuraft::logger>(logger);
        // listener_ was already created in the constructor; nothing to do here.
        client_factory_ = std::make_shared<GrpcRpcClientFactory>();
        scheduler_ = std::make_shared<SimpleDelayedTaskScheduler>();
        smgr_ptr_ = std::dynamic_pointer_cast<nuraft::state_mgr>(smgr_);

        nuraft::context* ctx = new nuraft::context(
            smgr_ptr_,
            sm_,
            listener_,
            logger_ptr_,
            client_factory_,
            scheduler_,
            params);

        raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx);

        if (listener_) {
            listener_->listen(raft_instance_);
            LOG(INFO) << "RAFT (" << srv_id_ << "): Started listening on " << endpoint_ << " (ET: " << params.election_timeout_lower_bound_ << ")";
        } else {
            LOG(WARNING) << "RAFT (" << srv_id_ << "): listener not active (disabled or failed to start) for endpoint '" << endpoint_ << "'";
        }

        ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
            if (type == nuraft::cb_func::BecomeLeader) {
                if (config_.is_witness) {
                    LOG(WARNING) << "RAFT (" << srv_id_ << "): A witness became leader! Resigning immediately.";
                    YieldLeadership();
                } else {
                    RaftStatusManager::Get().AddEvent("Became LEADER");
                    auto status = RaftStatusManager::Get().GetStatus();
                    status.role = "LEADER";
                    RaftStatusManager::Get().UpdateStatus(status);
                    auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
                    if (sm_ptr)
                        sm_ptr->on_role_change(nuraft::srv_role::leader);
                    if (role_change_cb_)
                        role_change_cb_(nuraft::srv_role::leader);
                    UpdateParticipants();
                }
            } else if (type == nuraft::cb_func::BecomeFollower) {
                RaftStatusManager::Get().AddEvent("Became FOLLOWER");
                auto status = RaftStatusManager::Get().GetStatus();
                status.role = "FOLLOWER";
                RaftStatusManager::Get().UpdateStatus(status);
                auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
                if (sm_ptr)
                    sm_ptr->on_role_change(nuraft::srv_role::follower);
                if (role_change_cb_)
                    role_change_cb_(nuraft::srv_role::follower);
                UpdateParticipants();
            } else if (type == nuraft::cb_func::NewConfig) {
                LOG(INFO) << "RAFT (" << srv_id_ << "): New cluster configuration detected";
                UpdateParticipants();
            }
            return nuraft::cb_func::ReturnCode::Ok;
        });

        return absl::OkStatus();
    }

    absl::Status RaftNode::SendEntry(const RaftAppLogEntry& entry) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        size_t size = entry.ByteSizeLong();
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size);
        if (size > 0) {
            entry.SerializeToArray(buf->data_begin(), static_cast<int>(size));
        }
        buf->pos(0);

        // Use append_entries_ext to capture the exact log index assigned to our entry.
        std::atomic<uint64_t> my_log_idx{0};
        nuraft::raft_server::req_ext_params ext;
        ext.after_precommit_ = [&my_log_idx](const nuraft::raft_server::req_ext_cb_params& p) {
            my_log_idx.store(p.log_idx, std::memory_order_release);
        };

        auto result = raft_instance_->append_entries_ext({buf}, ext);
        if (!result) {
            return absl::InternalError("Failed to initiate append_entries");
        }

        if (result->get_accepted()) {
            // Wait until the state machine has applied the entry to storage.
            // append_entries() returns after Raft commit (quorum), but the
            // state machine commit() callback that writes to RocksDB runs
            // asynchronously. We must wait for it to complete before returning
            // so that a subsequent Get sees the written value.
            uint64_t target_idx = my_log_idx.load(std::memory_order_acquire);
            if (target_idx == 0) {
                // Fallback: precommit callback may not have fired yet; use last log idx.
                target_idx = raft_instance_->get_last_log_idx();
            }
            auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
            if (sm_ptr) {
                sm_ptr->WaitUntilApplied(target_idx);
            }
            return absl::OkStatus();
        }

        auto result_code = result->get_result_code();
        if (result_code == nuraft::cmd_result_code::NOT_LEADER) {
            return absl::FailedPreconditionError("Not the leader");
        }

        return absl::InternalError(absl::StrFormat("Entry not accepted, code %d", (int)result_code));
    }

    absl::Status RaftNode::JoinCluster(int32_t server_id, const std::string& endpoint) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        // First check if the server is already in our configuration.
        try {
            auto cur_cfg = raft_instance_->get_config();
            if (cur_cfg) {
                for (auto& s : cur_cfg->get_servers()) {
                    if ((int32_t)s->get_id() == server_id) {
                        LOG(INFO) << "JoinCluster: server " << server_id << " already present — treating as success";
                        return absl::OkStatus();
                    }
                }
            }
        } catch (...) {
            // If config fetch fails, continue with add_srv.
        }

        nuraft::srv_config srv(server_id, endpoint);
        auto result = raft_instance_->add_srv(srv);
        if (!result)
            return absl::InternalError("Failed to initiate add_srv");

        if (result->get_accepted()) {
            LOG(INFO) << "JoinCluster: add_srv accepted for server " << server_id << " at " << endpoint;
            return absl::OkStatus();
        } else {
            auto result_code = result->get_result_code();
            LOG(ERROR) << "JoinCluster: add_srv failed with code " << (int)result_code;
            if (result_code == nuraft::cmd_result_code::NOT_LEADER) {
                return absl::FailedPreconditionError("Not the leader");
            }
            // NuRaft sometimes returns a transient failure while another add is in progress.
            // Empirically this appears as code -7 with log "previous adding server is in progress".
            // Surface this as UNAVAILABLE so callers will naturally retry with backoff.
            if ((int)result_code == -7 || result_code == nuraft::cmd_result_code::SERVER_NOT_FOUND) {
                LOG(WARNING) << "JoinCluster: Transient NuRaft failure " << (int)result_code << " — retrying";
                return absl::UnavailableError(absl::StrFormat("Raft add_srv transient failure: %d", (int)result_code));
            }
            return absl::InternalError(absl::StrFormat("add_srv failed with code %d", (int)result_code));
        }
    }

    absl::Status RaftNode::LeaveCluster(int32_t server_id) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        auto result = raft_instance_->remove_srv(server_id);
        if (!result)
            return absl::InternalError("Failed to initiate remove_srv");

        if (result->get_accepted()) {
            LOG(INFO) << "LeaveCluster: remove_srv accepted for server " << server_id;
            return absl::OkStatus();
        } else {
            auto result_code = result->get_result_code();
            LOG(ERROR) << "LeaveCluster: remove_srv failed with code " << (int)result_code;
            if (result_code == nuraft::cmd_result_code::NOT_LEADER) {
                return absl::FailedPreconditionError("Not the leader");
            }
            return absl::InternalError("remove_srv failed");
        }
    }

    int32_t RaftNode::GetId() const {
        return srv_id_;
    }

    absl::Status RaftNode::RequestLeadership() {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");
        if (raft_instance_->request_leadership()) {
            return absl::OkStatus();
        } else {
            return absl::InternalError("Failed to request leadership");
        }
    }

    absl::Status RaftNode::YieldLeadership() {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");
        raft_instance_->yield_leadership();
        return absl::OkStatus();
    }

    void RaftNode::UpdateParticipants() const {
        if (!raft_instance_)
            return;
        auto config = raft_instance_->get_config();
        std::map<std::string, SystemInfo::RaftParticipant> parts;
        int32_t leader_id = -1;
        try {
            leader_id = (int32_t)raft_instance_->get_leader();
        } catch (...) {
            leader_id = -1;
        }
        std::string leader_endpoint;
        for (auto& srv : config->get_servers()) {
            SystemInfo::RaftParticipant p;
            p.id = srv->get_id();
            p.endpoint = srv->get_endpoint();
            p.raft_addr = srv->get_endpoint();
            
            // Try to infer RPC/Web addresses from Raft address if they follow standard port mapping
            size_t colon = p.endpoint.find(':');
            if (colon != std::string::npos) {
                std::string host = p.endpoint.substr(0, colon);
                int raft_port = std::stoi(p.endpoint.substr(colon + 1));
                
                // Heuristic: Web is often raft_port + 2000 or similar? 
                // Actually, let's just use what we have.
                // If it's localhost, we can use the cluster mapping from launch_cluster.sh
                // But better to just show the Raft endpoint for now if we can't be sure.
            }

            parts[p.endpoint] = p;
            if ((int32_t)srv->get_id() == leader_id) {
                leader_endpoint = p.endpoint;
            }
        }
        SystemInfo::Get().SetRaftParticipants(parts);
        if (!leader_endpoint.empty()) {
            SystemInfo::Get().SetRaftLeader(leader_endpoint);
        }
    }

    void RaftNode::UpdateStatus() const {
        if (!raft_instance_)
            return;
        RaftStatus status = RaftStatusManager::Get().GetStatus();
        status.term = raft_instance_->get_term();
        status.commit_index = raft_instance_->get_committed_log_idx();
        if (raft_instance_->is_leader())
            status.role = "LEADER";
        else
            status.role = "FOLLOWER";
        RaftStatusManager::Get().UpdateStatus(status);
    }

    void RaftNode::SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb) {
        role_change_cb_ = cb;
    }

    RaftStatus RaftNode::GetStatus() {
        return RaftStatusManager::Get().GetStatus();
    }

    bool RaftNode::isLeader() {
        return raft_instance_ && raft_instance_->is_leader();
    }

    bool RaftNode::isLeaderInQuorum() {
        if (!raft_instance_ || !raft_instance_->is_leader()) return false;
        
        auto cfg = raft_instance_->get_config();
        if (!cfg) return true; // Should not happen if initialized
        
        // A node is leader in quorum if it's the leader AND either:
        // 1. There are multiple voting members in the cluster (it has joined a group).
        // 2. Or, it's the only member AND this is intended (e.g., initial root cluster).
        // For WatzDB, we check if node_id 0 exists and if we're connected to it if we're not it.
        if (cfg->get_servers().size() > 1) {
            // Check if we have seen enough heartbeats from peers to consider ourselves healthy.
            // NuRaft handles this internally but we can do a sanity check.
            return true;
        }
        
        // If it's a single-node cluster, we only consider it "effective" if it's 
        // the seed node (server_id == 0).
        if (srv_id_ == 0) return true;
        
        return false;
    }

    bool RaftNode::isHealthy() {
        if (!raft_instance_) return false;
        // Healthy if we are leader or if we have a known leader and we are not lagging too much
        if (raft_instance_->is_leader()) {
            // If leader, we're only healthy if we have a quorum or are the seed node
            return isLeaderInQuorum();
        }
        return raft_instance_->get_leader() != -1;
    }

    void RaftNode::RegisterRaftWithBuilder(::grpc::ServerBuilder& builder) {
        if (listener_) {
            auto gl = std::dynamic_pointer_cast<GrpcRpcListener>(listener_);
            if (gl) {
                gl->register_with_builder(builder);
            }
        }
    }

    absl::Status RaftNode::Shutdown() {
        // Stop accepting new connections and active sessions first, then release listener resources
        if (listener_) {
            listener_->shutdown();
            listener_->stop();
            listener_.reset();
        }

        // Shutdown raft core next
        if (raft_instance_) {
            raft_instance_->shutdown();
            raft_instance_.reset();
        }

        // Drop references to auxiliary components to enforce destruction order
        client_factory_.reset();
        scheduler_.reset();
        logger_ptr_.reset();
        smgr_ptr_.reset();
        sm_.reset();
        smgr_.reset();

        return absl::OkStatus();
    }
} // namespace watzdb::raft
