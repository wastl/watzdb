#include "state_machine.h"
#include "distributed_lock.h"
#include "raft_node.h"
#include <iomanip>
#include <sstream>
#include <cstring>

namespace watzdb::raft {
    StateMachine::StateMachine(RaftNode* node, std::shared_ptr<prometheus::Registry> reg, const std::string& name)
        : node_(node), registry_(reg), name_(name),
          lock_state_(std::make_unique<DistributedLockState>()) {
        if (registry_) {
            election_counter_ = &prometheus::BuildCounter()
                                 .Name("raft_election_total")
                                 .Help("Total number of raft elections")
                                 .Labels({{"name", name_}})
                                 .Register(*registry_);
            role_change_counter_ = &prometheus::BuildCounter()
                                    .Name("raft_role_change_total")
                                    .Help("Total number of raft role changes")
                                    .Labels({{"name", name_}})
                                    .Register(*registry_);
        }
    }

    StateMachine::~StateMachine() {
    }

    nuraft::ptr<nuraft::buffer> StateMachine::commit(const nuraft::ulong log_idx, nuraft::buffer& data) {
        if (data.size() > 0) {
            RaftAppLogEntry entry;
            // Parse application entry payload. Tolerate a legacy trailing null byte.
            bool parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size()));
            if (!parsed && data.data()[data.size() - 1] == 0) {
                parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size() - 1));
            }
            if (parsed) {
                if (entry.type() == RaftAppLogEntry::LOCK_ACQUIRE) {
                    const auto& req = entry.lock_request();
                    bool granted = lock_state_->ApplyAcquire(req.resource_name(), req.owner_id());
                    LOG(INFO) << "DistributedLock ACQUIRE resource=" << req.resource_name()
                              << " owner=" << req.owner_id()
                              << (granted ? " GRANTED" : " QUEUED");
                } else if (entry.type() == RaftAppLogEntry::LOCK_RELEASE) {
                    const auto& req = entry.lock_request();
                    lock_state_->ApplyRelease(req.resource_name(), req.owner_id());
                    LOG(INFO) << "DistributedLock RELEASE resource=" << req.resource_name()
                              << " owner=" << req.owner_id();
                } else if (node_) {
                    auto status = node_->ApplyEntry(entry);
                    if (!status.ok()) {
                        LOG(ERROR) << "ApplyEntry failed at index " << log_idx << ": " << status.message();
                    }
                }
            } else {
                LOG(WARNING) << "Ignoring non-application Raft log at index " << log_idx << " (parse failed)";
            }
        }

        last_committed_idx_ = log_idx;
        apply_cv_.notify_all();
        return nullptr;
    }

    nuraft::ptr<nuraft::buffer> StateMachine::pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) {
        return nullptr;
    }

    void StateMachine::rollback(const nuraft::ulong log_idx, nuraft::buffer& data) {
    }

    void StateMachine::save_snapshot_data(nuraft::snapshot& /*s*/, const nuraft::ulong offset, nuraft::buffer& data) {
        std::lock_guard lk(snapshot_mu_);
        if (offset == 0) snapshot_bytes_.clear();
        const size_t n = data.size();
        snapshot_bytes_.insert(snapshot_bytes_.end(), data.data_begin(), data.data_begin() + n);
    }

    bool StateMachine::apply_snapshot(nuraft::snapshot& s) {
        {
            std::lock_guard lk(snapshot_mu_);
            auto buf = s.serialize();
            last_snapshot_ = nuraft::snapshot::deserialize(*buf);
            last_committed_idx_ = s.get_last_log_idx();
        }
        std::string bytes;
        {
            std::lock_guard lk(snapshot_mu_);
            bytes.assign(reinterpret_cast<const char*>(snapshot_bytes_.data()), snapshot_bytes_.size());
        }
        if (node_) {
            auto st = node_->ApplySnapshot(bytes, s.get_last_log_idx(), s.get_last_log_term());
            if (!st.ok()) {
                LOG(ERROR) << "ApplySnapshot failed: " << st.message();
                return false;
            }
        }
        return true;
    }

    int StateMachine::read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) {
        std::lock_guard lk(snapshot_mu_);
        if (offset >= snapshot_bytes_.size()) return 0;
        size_t remain = snapshot_bytes_.size() - static_cast<size_t>(offset);
        size_t to_copy = std::min(static_cast<size_t>(data.size()), remain);
        std::memcpy(data.data_begin(), snapshot_bytes_.data() + offset, to_copy);
        data.pos(0);
        return static_cast<int>(to_copy);
    }

    nuraft::ptr<nuraft::snapshot> StateMachine::last_snapshot() {
        std::lock_guard<std::mutex> lk(snapshot_lock_);
        return last_snapshot_;
    }

    nuraft::ulong StateMachine::last_commit_index() {
        return last_committed_idx_;
    }

    void StateMachine::create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) {
        std::string bytes = node_ ? node_->SerializeSnapshot() : std::string();
        {
            std::lock_guard lk(snapshot_mu_);
            snapshot_bytes_.assign(bytes.begin(), bytes.end());
            s.set_type(nuraft::snapshot::raw_binary);
            if (snapshot_bytes_.empty()) snapshot_bytes_.push_back(0);
            s.set_size(snapshot_bytes_.size());
            auto buf = s.serialize();
            last_snapshot_ = nuraft::snapshot::deserialize(*buf);
        }
        if (node_) node_->SaveSnapshotMeta(s);
        if (when_done) {
            nuraft::ptr<std::exception> err;
            bool res = true;
            when_done(res, err);
        }
    }

    void StateMachine::on_role_change(nuraft::srv_role role) {
        if (role_change_counter_) {
            role_change_counter_->Add({}).Increment();
        }
        if (role == nuraft::srv_role::leader) {
            if (election_counter_) {
                election_counter_->Add({}).Increment();
            }
        }
    }
} // namespace watzdb::raft
