#ifndef WATZDB_WATZUP_RAFT_NODE_H
#define WATZDB_WATZUP_RAFT_NODE_H

#include "services/common/raft/raft_node.h"
#include "services/common/raft/state_machine.h"
#include "services/common/raft/distributed_lock.h"
#include "raft.pb.h"
#include <unordered_map>
#include <mutex>
#include <string>
#include <memory>

namespace watzdb {

/**
 * @brief Raft state machine for Watzup that manages distributed locks.
 *
 * Applies LOCK_ACQUIRE and LOCK_RELEASE log entries to the in-memory
 * DistributedLockState, which notifies waiting threads when locks change.
 */
class WatzupStateMachine : public raft::StateMachine {
public:
    WatzupStateMachine(std::shared_ptr<prometheus::Registry> reg)
        : raft::StateMachine(reg, "Watzup") {}

    /** @brief NuRaft commit callback — applies lock entries to the lock state. */
    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;

    /** @brief Access the distributed lock state (for use by WatzupRaftNode). */
    raft::DistributedLockState& LockState() { return lock_state_; }

    /** @brief Serialize snapshot (lock state). */
    std::string SerializeSnapshot();
    /** @brief Apply snapshot (restore lock state). */
    absl::Status ApplySnapshot(const std::string& bytes, uint64_t last_idx, uint64_t last_term);

private:
    raft::DistributedLockState lock_state_;
};

/**
 * @brief Raft node for Watzup that provides distributed locking.
 *
 * Implements DistributedLockManager using Raft consensus so that locks
 * are serialized across all watzup instances in the cluster.
 *
 * Usage (analogous to std::mutex / std::lock_guard):
 *   auto guard = raft_node->Lock("sequence:employees_id_seq");
 *   // ... read-modify-write on RocksDB ...
 *   // guard destructor calls Unlock automatically
 */
class WatzupRaftNode : public raft::RaftNode, public raft::DistributedLockManager {
public:
    WatzupRaftNode(const raft::RaftConfig& config,
                   std::shared_ptr<WatzupStateMachine> sm);

    /** @brief Apply a committed log entry (handled in state machine commit). */
    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override { return absl::OkStatus(); }

    /** @brief Override to inject WatzupStateMachine instead of default StateMachineProxy. */
    nuraft::ptr<nuraft::state_machine> CreateStateMachine() override;

    /** @brief Serialize snapshot via state machine. */
    std::string SerializeSnapshot() override;
    /** @brief Apply snapshot via state machine. */
    absl::Status ApplySnapshot(const std::string& bytes, uint64_t last_idx, uint64_t last_term) override;

    // -------------------------------------------------------------------------
    // DistributedLockManager interface
    // -------------------------------------------------------------------------

    /**
     * @brief Acquire a distributed lock on the named resource.
     *
     * Submits a LOCK_ACQUIRE Raft entry and blocks until the state machine
     * confirms this node holds the lock. If the resource is already locked,
     * retries until the timeout expires.
     *
     * @param resource_name  Name of the resource to lock.
     * @param timeout        Maximum time to wait.
     * @return DistributedLockGuard (RAII) on success, or empty optional on timeout.
     */
    std::optional<raft::DistributedLockGuard> Lock(
        const std::string& resource_name,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(10000)) override;

    /**
     * @brief Release a distributed lock on the named resource.
     *
     * Submits a LOCK_RELEASE Raft entry. Normally called via the
     * DistributedLockGuard destructor.
     *
     * @param resource_name  Name of the resource to unlock.
     */
    void Unlock(const std::string& resource_name) override;

    /**
     * @brief Check whether a resource is currently locked.
     * @param resource_name  Name of the resource.
     * @return true if locked.
     */
    bool IsLocked(const std::string& resource_name) const override;

    WatzupStateMachine* GetStateMachine() { return sm_.get(); }

    /** @brief Release a lock using a specific owner_id (used by guard callback). */
    void UnlockWithOwner(const std::string& resource_name, const std::string& owner_id);

private:
    /** @brief Submit a LOCK_ACQUIRE or LOCK_RELEASE entry to Raft. */
    bool SubmitLockEntry(RaftAppLogEntry::Type type,
                         const std::string& resource_name,
                         const std::string& owner_id);

    std::shared_ptr<WatzupStateMachine> sm_;
};

} // namespace watzdb

#endif // WATZDB_WATZUP_RAFT_NODE_H
