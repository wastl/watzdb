#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H

#include <string>
#include <vector>
#include <memory>

#include "raft_config.h"
#include "raft.pb.h"
#include "raft_status.h"
#include "absl/status/status.h"

#include "raft_server.h"

namespace watzdb::raft {

/**
 * @brief Base class for a RAFT node.
 * 
 * This class encapsulates the RAFT server and state management logic.
 * Applications should inherit from this class and implement ApplyEntry
 * to handle committed log entries.
 */
class RaftNode {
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
    absl::Status SendEntry(const RaftLogEntry& entry);

    /**
     * @brief Apply a committed log entry to the state machine.
     * 
     * This method must be implemented by derived classes to perform the actual
     * work when an entry is committed by the cluster.
     * @param entry The committed log entry.
     * @return absl::Status OK if application succeeded, error otherwise.
     */
    virtual absl::Status ApplyEntry(const RaftLogEntry& entry) = 0;

    /**
     * @brief Join an existing cluster by adding this node or another server.
     * @param server_id ID of the server to add.
     * @param endpoint Endpoint of the server to add.
     * @return absl::Status OK if the request was accepted, error otherwise.
     */
    absl::Status JoinCluster(int32_t server_id, const std::string& endpoint);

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
     * @brief Shut down the RAFT node and stop the server.
     * @return absl::Status OK if shutdown succeeded.
     */
    absl::Status Shutdown();

    const RaftConfig& GetConfig() const { return config_; }

protected:
    /** @brief The configuration used to initialize this node. */
    RaftConfig config_;

    /** @brief The underlying RAFT server implementation. */
    std::unique_ptr<RaftServer> raft_server_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
