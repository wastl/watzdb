#ifndef WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
#define WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H

#include <libnuraft/nuraft.hxx>
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <atomic>
#include <string>
#include <memory>
#include <mutex>
#include <condition_variable>
#include "absl/log/log.h"
#include "raft.pb.h"

namespace watzdb::raft {

// Forward declarations
class RaftNode;
class DistributedLockState;

/**
 * @brief Base class for NuRaft state machine.
 *
 * Handles snapshotting, distributed lock state, and application entry dispatch.
 * Calls RaftNode::ApplyEntry for application-level entries and applies
 * LOCK_ACQUIRE / LOCK_RELEASE entries to the embedded DistributedLockState.
 */
class StateMachine : public nuraft::state_machine {
public:
    /**
     * @brief Construct a new StateMachine.
     * @param node  Back-pointer to the owning RaftNode (for ApplyEntry callbacks).
     * @param reg   Prometheus registry for metrics.
     * @param name  Name used for metrics labels.
     */
    StateMachine(RaftNode* node, std::shared_ptr<prometheus::Registry> reg, const std::string& name);

    ~StateMachine() override;

    /** @brief NuRaft commit callback — parses entry, applies locks, calls ApplyEntry. */
    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;

    /** @brief NuRaft callback before committing. */
    nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;

    /** @brief NuRaft callback to rollback an uncommitted entry. */
    void rollback(const nuraft::ulong log_idx, nuraft::buffer& data) override;

    /** @brief NuRaft callback to save snapshot data. */
    void save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;

    /** @brief NuRaft callback to apply a snapshot. */
    bool apply_snapshot(nuraft::snapshot& s) override;

    /** @brief NuRaft callback to read snapshot data. */
    int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;

    /** @brief Get the last snapshot. */
    nuraft::ptr<nuraft::snapshot> last_snapshot() override;

    /** @brief Get the last committed index. */
    nuraft::ulong last_commit_index() override;

    /** @brief Create a new snapshot. */
    void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override;

    /** @brief Callback for role changes. */
    void on_role_change(nuraft::srv_role role);

    /** @brief Wait until the state machine has applied at least target_idx, or timeout. */
    void WaitUntilApplied(uint64_t target_idx, std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
        std::unique_lock lk(apply_mu_);
        bool applied = apply_cv_.wait_for(lk, timeout, [&] {
            return last_committed_idx_.load() >= target_idx;
        });
        if (!applied) {
            LOG(WARNING) << "WaitUntilApplied timed out waiting for log index " << target_idx
                         << ", current=" << last_committed_idx_.load();
        }
    }

    /** @brief Access the embedded distributed lock state. */
    DistributedLockState& LockState() { return *lock_state_; }
    const DistributedLockState& LockState() const { return *lock_state_; }

    /** @brief Restore persisted snapshot metadata (called on startup). */
    void RestoreSnapshotMeta(nuraft::ptr<nuraft::snapshot> snap) {
        std::lock_guard lk(snapshot_lock_);
        last_snapshot_ = snap;
        last_committed_idx_ = snap->get_last_log_idx();
    }

protected:
    RaftNode* node_;
    std::shared_ptr<prometheus::Registry> registry_;
    std::string name_;
    std::atomic<uint64_t> last_committed_idx_{0};
    std::mutex apply_mu_;
    std::condition_variable apply_cv_;
    std::atomic<int> election_count_{0};
    prometheus::Family<prometheus::Counter>* election_counter_{nullptr};
    prometheus::Family<prometheus::Counter>* role_change_counter_{nullptr};
    nuraft::ptr<nuraft::snapshot> last_snapshot_{nullptr};
    mutable std::mutex snapshot_lock_;

private:
    std::unique_ptr<DistributedLockState> lock_state_;
    std::mutex snapshot_mu_;
    std::vector<uint8_t> snapshot_bytes_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
