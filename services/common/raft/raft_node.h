#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H

#include <libnuraft/nuraft.hxx>
#include "services/common/system_info.h"
#include <prometheus/registry.h>
#include <string>
#include <vector>
#include <memory>
#include <functional>

#include "raft_config.h"
#include "raft.pb.h"
#include "raft_status.h"
#include "state_manager.h"
#include "state_machine.h"
#include "absl/status/status.h"
#include <grpcpp/grpcpp.h>
#include <optional>
#include <functional>
#include <chrono>

// LockManager interface — included here so RaftNode can implement it
#include "services/common/raft/distributed_lock.h"

namespace watzdb::raft {


/**
 * @brief Base class for a RAFT node.
 *
 * This class encapsulates the RAFT server and state management logic.
 * Applications should inherit from this class and implement ApplyEntry
 * to handle committed log entries.
 *
 * RaftNode also implements distributed locking via Raft consensus.
 * Use Lock()/Unlock() to acquire/release named locks across the cluster.
 */
class RaftNode : public LockManager {
public:
    /**
     * @brief Construct a new RaftNode with the given configuration.
     * @param config The configuration for the RAFT node.
     */
    RaftNode(const RaftConfig& config);
    virtual ~RaftNode();

    /**
     * @brief Initialize the RAFT node and start the server.
     * @return absl::Status OK if initialization succeeded, error otherwise.
     */
    absl::Status Initialize();

    /**
     * @brief Send an entry to the RAFT cluster for replication and commitment.
     * 
     * This method should only be called on the leader node.
     * @param entry The log entry to send.
     * @return absl::Status OK if the entry was accepted, error otherwise.
     */
    absl::Status SendEntry(const RaftAppLogEntry& entry);

    /**
     * @brief Apply a committed log entry to the state machine.
     * 
     * This method can be overridden by derived classes to perform additional
     * work when an entry is committed by the cluster. Default is a no-op.
     * @param entry The committed log entry.
     * @return absl::Status OK if application succeeded, error otherwise.
     */
    virtual absl::Status ApplyEntry(const RaftAppLogEntry& entry) { return absl::OkStatus(); }

    // Snapshot hooks for application state. Default: empty snapshot, no-op apply.
    // Derived classes should override to persist/restore their state.
    virtual std::string SerializeSnapshot() { return std::string(); }
    virtual absl::Status ApplySnapshot(const std::string& snapshot_bytes, uint64_t /*last_idx*/, uint64_t /*last_term*/) { return absl::OkStatus(); }

    /**
     * @brief Factory hook called by Initialize() to create the NuRaft state machine.
     * Override in derived classes to inject a custom state machine.
     * The default creates a StateMachineProxy wrapping this node.
     */
    virtual nuraft::ptr<nuraft::state_machine> CreateStateMachine();

    /**
     * @brief Join an existing cluster by adding this node or another server.
     * @param server_id ID of the server to add.
     * @param endpoint Endpoint of the server to add.
     * @return absl::Status OK if the request was accepted, error otherwise.
     */
    absl::Status JoinCluster(int32_t server_id, const std::string& endpoint);

    /**
     * @brief Remove a server from the cluster.
     * @param server_id ID of the server to remove.
     * @return absl::Status OK if the request was accepted, error otherwise.
     */
    absl::Status LeaveCluster(int32_t server_id);

    /**
     * @brief Get the current RAFT node ID.
     * @return Node ID.
     */
    int32_t GetId() const;

    /**
     * @brief Request this node to become the leader.
     * @return absl::Status OK if the request was accepted.
     */
    absl::Status RequestLeadership();

    /**
     * @brief Resign from being the leader.
     * @return absl::Status OK if the request was accepted.
     */
    absl::Status YieldLeadership();

    /**
     * @brief Update the list of cluster participants in SystemInfo.
     */
    void UpdateParticipants() const;

    /**
     * @brief Fetch current RAFT status and update RaftStatusManager.
     */
    void UpdateStatus() const;

    /**
     * @brief Set a callback for RAFT role changes (e.g., FOLLOWER to LEADER).
     * @param cb The callback function.
     */
    virtual void SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb);

    /**
     * @brief Get the current status of the RAFT node.
     * @return RaftStatus Current status (term, commit index, role, etc.).
     */
    RaftStatus GetStatus();

    /**
     * @brief Check if this node is currently the leader of the cluster.
     * @return true if leader, false otherwise.
     */
    virtual bool isLeader();

    /**
     * @brief Check if this node is the leader and is part of a quorum or is a single-node cluster (not joined).
     * @return true if effective leader, false otherwise.
     */
    virtual bool isLeaderInQuorum();

    /**
     * @brief Check if the node is "healthy" from RAFT perspective (has leader/is leader).
     */
    virtual bool isHealthy();

    /**
     * @brief Register the RAFT transport service with an external gRPC ServerBuilder (shared port).
     * Must be called before Initialize() completes listen(), i.e., before server build.
     */
    void RegisterRaftWithBuilder(::grpc::ServerBuilder& builder);

    /**
     * @brief Shut down the RAFT node and stop the server.
     * @return absl::Status OK if shutdown succeeded.
     */
    absl::Status Shutdown();

    const RaftConfig& GetConfig() const { return config_; }

    // -------------------------------------------------------------------------
    // Distributed locking (LockManager interface, Raft-backed)
    // -------------------------------------------------------------------------

    /**
     * @brief Acquire a distributed lock on the named resource.
     *
     * Submits a LOCK_ACQUIRE Raft entry and blocks until the state machine
     * confirms this node holds the lock. Retries until timeout expires.
     *
     * @param resource_name  Name of the resource to lock.
     * @param timeout        Maximum time to wait.
     * @return DistributedLockGuard (RAII) on success, or empty optional on timeout.
     */
    std::optional<DistributedLockGuard> Lock(
        const std::string& resource_name,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(10000)) override;

    /**
     * @brief Release a distributed lock on the named resource.
     *
     * Normally called via the DistributedLockGuard destructor.
     */
    void Unlock(const std::string& resource_name) override;

    /** @brief Release a lock using a specific owner_id (used by guard callback). */
    void UnlockWithOwner(const std::string& resource_name, const std::string& owner_id);

    /**
     * @brief Check whether a resource is currently locked.
     */
    bool IsLocked(const std::string& resource_name) const override;

protected:
    /** @brief The configuration used to initialize this node. */
    RaftConfig config_;

    int srv_id_;
    std::string endpoint_;
    std::string name_;
    std::shared_ptr<prometheus::Registry> registry_;
    nuraft::ptr<nuraft::state_machine> sm_;
    nuraft::ptr<StateManager> smgr_;
    nuraft::ptr<nuraft::rpc_listener> listener_;
    nuraft::ptr<nuraft::rpc_client_factory> client_factory_;
    nuraft::ptr<nuraft::delayed_task_scheduler> scheduler_;
    nuraft::ptr<nuraft::logger> logger_ptr_;
    nuraft::ptr<nuraft::state_mgr> smgr_ptr_;

    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::function<void(nuraft::srv_role)> role_change_cb_;
    std::shared_ptr<DistributedLockStateMachine> lock_sm_;

    DistributedLockStateMachine* GetLockStateMachine() const;

    friend class RaftNodeTest;
    friend class RaftCommonTest;

public:
    /** @brief Persist snapshot metadata to disk so it survives restarts. */
    void SaveSnapshotMeta(nuraft::snapshot& s);
    /** @brief Load persisted snapshot metadata from disk. Returns nullptr if none. */
    nuraft::ptr<nuraft::snapshot> LoadSnapshotMeta();
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
