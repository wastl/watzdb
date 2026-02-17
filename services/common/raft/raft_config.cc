//
// Created by wastl on 17.02.26.
//
#include "raft_config.h"

watzdb::raft::RaftConfig watzdb::raft::CreateRaftConfig(const std::string& server_name, int32_t node_id,
                                                        const watzdb::RaftConfig& config) {
    RaftConfig raft_cfg;
    raft_cfg.node_id = node_id; // 1-based
    raft_cfg.endpoint = config.raft_endpoint();
    raft_cfg.log_name = absl::StrFormat("%s_N%d", server_name, node_id);
    raft_cfg.log_path = config.log_path();

    if (config.heartbeat_interval_ms() > 0)
        raft_cfg.heartbeat_interval_ms = config.heartbeat_interval_ms();
    if (config.election_timeout_lower_ms() > 0)
        raft_cfg.election_timeout_lower_ms = config.election_timeout_lower_ms();
    if (config.election_timeout_upper_ms() > 0)
        raft_cfg.election_timeout_upper_ms = config.election_timeout_upper_ms();
    if (config.snapshot_threshold() > 0)
        raft_cfg.snapshot_threshold = config.snapshot_threshold();
    raft_cfg.auto_forwarding = config.auto_forwarding();
    raft_cfg.log_mode = config.log_mode() == RaftConfig_LogMode_DISK
                            ? LogMode::DISK
                            : LogMode::MEMORY;

    if (raft_cfg.node_id > 1) {
        size_t colon = config.raft_endpoint().find(':');
        if (colon != std::string::npos) {
            std::string host = config.raft_endpoint().substr(0, colon);
            int port = std::stoi(config.raft_endpoint().substr(colon + 1));
            raft_cfg.seed_endpoint = host + ":" + std::to_string(port - (raft_cfg.node_id - 1));
        }
    }
    return raft_cfg;
}
