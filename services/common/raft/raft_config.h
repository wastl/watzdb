#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_CONFIG_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_CONFIG_H

#include <config.pb.h>
#include <string>
#include <memory>
#include <prometheus/registry.h>

namespace watzdb::raft {
    /**
     * @brief Mode for RAFT log storage.
     */
    enum class LogMode {
        /** @brief Store logs only in memory. */
        MEMORY,
        /** @brief Store logs on disk for persistence. */
        DISK
    };

    /**
     * @brief Configuration for a RaftNode.
     */
    struct RaftConfig {
        /** @brief Unique ID for this node. */
        int node_id;
        /** @brief RAFT endpoint (host:port) for communication between nodes. */
        std::string endpoint;
        /** @brief Endpoint of another node to join an existing cluster. Empty for the first node. */
        std::string seed_endpoint;
        /** @brief Prometheus registry for metrics. */
        std::shared_ptr<prometheus::Registry> registry;
        /** @brief Log storage mode (MEMORY or DISK). */
        LogMode log_mode = LogMode::MEMORY;
        /** @brief Name of the log, used for identification and metrics. */
        std::string log_name = "Raft";
        /** @brief Directory or file path for log storage when log_mode is DISK. */
        std::string log_path = "";
        /** @brief Automatically forward requests to the leader. */
        bool auto_forwarding = true;
        /** @brief Whether to create and start a network listener (disable in some unit tests). */
        bool enable_listener = true;
        /** @brief Heartbeat interval in milliseconds. */
        int heartbeat_interval_ms = 1000;
        /** @brief Election timeout lower bound in milliseconds. */
        int election_timeout_lower_ms = 2000;
        /** @brief Election timeout upper bound in milliseconds. */
        int election_timeout_upper_ms = 4000;
        /** @brief Snapshot threshold (number of log entries). */
        int snapshot_threshold = 1000;
        /** @brief Number of log entries to keep beyond the last snapshot (0 = 2x snapshot_threshold). */
        int reserved_log_items = 0;
        /** @brief Whether this node is a witness (no-op apply, cannot be leader). */
        bool is_witness = false;
    };

    RaftConfig CreateRaftConfig(const std::string& server_name, int32_t node_id, const watzdb::RaftConfig& config);
} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_CONFIG_H
