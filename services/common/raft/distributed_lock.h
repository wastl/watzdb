/**
 * @file distributed_lock.h
 * @brief Generic distributed locking over Raft consensus.
 *
 * Provides LockManager — the abstract base for lock managers — along with
 * used similarly to std::mutex / std::lock_guard / std::condition_variable,
 * but serializes lock acquisition across all nodes in a Raft cluster.
 *
 * Usage:
 *   auto guard = lock_manager->Lock("my_resource");  // blocks until acquired
 *   // ... critical section ...
 *   // guard destructor releases the lock automatically
 *
 * The lock state is maintained in the Raft state machine (in-memory on each
 * node). Acquiring a lock appends a LOCK_ACQUIRE entry; releasing appends a
 * LOCK_RELEASE entry. Because Raft serializes all entries, only one owner can
 * hold a lock at a time across the entire cluster.
 */
#ifndef WATZDB_SERVICES_COMMON_RAFT_DISTRIBUTED_LOCK_H
#define WATZDB_SERVICES_COMMON_RAFT_DISTRIBUTED_LOCK_H

#include <string>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <unordered_map>
#include <functional>
#include <chrono>
#include "absl/status/status.h"
#include "services/common/raft/state_machine.h"
#include "raft.pb.h"

namespace watzdb::raft {

/**
 * @brief RAII guard that releases a distributed lock on destruction.
 *
 * Analogous to std::lock_guard<DistributedMutex>.
 */
class DistributedLockGuard {
public:
    /**
     * @brief Construct a guard that will release the lock via the given callback.
     * @param resource_name  Name of the locked resource.
     * @param release_fn     Callable invoked on destruction to release the lock.
     */
    DistributedLockGuard(std::string resource_name,
                         std::function<void(const std::string&)> release_fn)
        : resource_name_(std::move(resource_name)),
          release_fn_(std::move(release_fn)),
          released_(false) {}

    /** @brief Move constructor — transfers ownership of the lock. */
    DistributedLockGuard(DistributedLockGuard&& other) noexcept
        : resource_name_(std::move(other.resource_name_)),
          release_fn_(std::move(other.release_fn_)),
          released_(other.released_) {
        other.released_ = true;
    }

    DistributedLockGuard(const DistributedLockGuard&) = delete;
    DistributedLockGuard& operator=(const DistributedLockGuard&) = delete;

    /** @brief Destructor — releases the lock if not already released. */
    ~DistributedLockGuard() {
        if (!released_ && release_fn_) {
            release_fn_(resource_name_);
        }
    }

    /** @brief Explicitly release the lock before the guard goes out of scope. */
    void Release() {
        if (!released_ && release_fn_) {
            released_ = true;
            release_fn_(resource_name_);
        }
    }

    const std::string& ResourceName() const { return resource_name_; }

private:
    std::string resource_name_;
    std::function<void(const std::string&)> release_fn_;
    bool released_;
};

/**
 * @brief Abstract base class for lock managers.
 *
 * Defines the interface for acquiring and releasing named locks.
 * Analogous to std::mutex but keyed by resource name.
 *
 * Concrete implementations:
 *   - LocalLockManager       — in-process mutexes for single-instance deployments.
 *   - DistributedLockManager — Raft-backed, for multi-node clusters.
 */
class LockManager {
public:
    virtual ~LockManager() = default;

    /**
     * @brief Acquire a lock on the named resource.
     *
     * Blocks until the lock is acquired or the timeout expires.
     * Analogous to std::mutex::lock() / std::unique_lock::lock().
     *
     * @param resource_name  Name of the resource to lock.
     * @param timeout        Maximum time to wait for the lock.
     * @return A DistributedLockGuard that releases the lock on destruction,
     *         or an empty optional if the timeout expired.
     */
    virtual std::optional<DistributedLockGuard> Lock(
        const std::string& resource_name,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(10000)) = 0;

    /**
     * @brief Release a previously acquired lock.
     *
     * Normally called via DistributedLockGuard destructor.
     * @param resource_name  Name of the resource to unlock.
     */
    virtual void Unlock(const std::string& resource_name) = 0;

    /**
     * @brief Check whether a resource is currently locked.
     * @param resource_name  Name of the resource.
     * @return true if locked, false otherwise.
     */
    virtual bool IsLocked(const std::string& resource_name) const = 0;
};

/**
 * @brief In-memory lock state maintained by the Raft state machine.
 *
 * This is the authoritative state that is replicated across all Raft nodes.
 * It tracks which resources are locked and by whom, and notifies waiters
 * when a lock becomes available.
 *
 * Thread-safe: all methods may be called from multiple threads.
 */
class DistributedLockState {
public:
    /**
     * @brief Apply a LOCK_ACQUIRE entry from the Raft log.
     *
     * If the resource is free, grants the lock to owner_id and notifies
     * any pending waiters for this specific owner. If already locked,
     * the entry is a no-op (the acquire will be retried).
     *
     * @param resource_name  Name of the resource.
     * @param owner_id       Unique identifier of the lock requester.
     * @return true if the lock was granted to this owner_id.
     */
    bool ApplyAcquire(const std::string& resource_name, const std::string& owner_id);

    /**
     * @brief Apply a LOCK_RELEASE entry from the Raft log.
     *
     * Releases the lock if held by owner_id, then notifies all waiters
     * so they can retry acquisition.
     *
     * @param resource_name  Name of the resource.
     * @param owner_id       Owner releasing the lock.
     */
    void ApplyRelease(const std::string& resource_name, const std::string& owner_id);

    /**
     * @brief Wait until owner_id holds the lock on resource_name, or timeout.
     *
     * Called by the acquire path after submitting the LOCK_ACQUIRE Raft entry.
     * Blocks until the state machine confirms this owner holds the lock.
     *
     * @param resource_name  Name of the resource.
     * @param owner_id       Owner waiting for confirmation.
     * @param timeout        Maximum wait time.
     * @return true if the lock was confirmed, false on timeout.
     */
    bool WaitForLock(const std::string& resource_name, const std::string& owner_id,
                     std::chrono::milliseconds timeout);

    /**
     * @brief Check whether a resource is currently locked.
     * @param resource_name  Name of the resource.
     * @return true if locked.
     */
    bool IsLocked(const std::string& resource_name) const;

    /**
     * @brief Get the current owner of a lock (empty string if unlocked).
     * @param resource_name  Name of the resource.
     * @return Owner ID string.
     */
    std::string GetOwner(const std::string& resource_name) const;

private:
    struct LockEntry {
        std::string owner_id;  // empty = unlocked
    };

    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::unordered_map<std::string, LockEntry> locks_;
};

/**
 * @brief Local (in-process) implementation of LockManager.
 *
 * Uses per-resource std::mutex objects for mutual exclusion within a single
 * process. This is the default lock manager used by SqlEngine when no
 * distributed Raft node is configured.
 */
class LocalLockManager : public LockManager {
public:
    std::optional<DistributedLockGuard> Lock(
        const std::string& resource_name,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(10000)) override;

    void Unlock(const std::string& resource_name) override;

    bool IsLocked(const std::string& resource_name) const override;

private:
    mutable std::mutex map_mu_;
    std::unordered_map<std::string, std::shared_ptr<std::mutex>> mutexes_;
    std::unordered_map<std::string, bool> locked_;
};

/**
 * @brief Raft state machine that manages distributed lock state.
 *
 * Applies LOCK_ACQUIRE and LOCK_RELEASE log entries to the in-memory
 * DistributedLockState, which notifies waiting threads when locks change.
 * Used internally by RaftNode::CreateStateMachine().
 */
class DistributedLockStateMachine : public StateMachine {
public:
    explicit DistributedLockStateMachine(std::shared_ptr<prometheus::Registry> reg,
                                         const std::string& name = "DistributedLock")
        : StateMachine(reg, name) {}

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;

    DistributedLockState& LockState() { return lock_state_; }

private:
    DistributedLockState lock_state_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_DISTRIBUTED_LOCK_H
