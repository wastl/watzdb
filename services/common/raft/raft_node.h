#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H

#include <string>
#include <vector>
#include <memory>

#include "raft.pb.h"
#include "raft_status.h"
#include "absl/status/status.h"
#include <prometheus/registry.h>

#include "raft_server.h"

namespace watzdb::raft {

struct RaftConfig {
    int node_id;
    std::string endpoint;
    std::string seed_endpoint;
    std::shared_ptr<prometheus::Registry> registry;
    std::string log_name = "Raft";
};

class RaftNode {
public:
    RaftNode(const RaftConfig& config);
    virtual ~RaftNode();

    absl::Status Initialize();

    absl::Status SendEntry(const RaftLogEntry& entry);

    virtual absl::Status ApplyEntry(const RaftLogEntry& entry) = 0;

    RaftStatus GetStatus();

    bool isLeader();

    nuraft::ptr<nuraft::raft_server> GetRaftInstance();

    absl::Status Shutdown();

    RaftConfig config_;
protected:
    std::unique_ptr<RaftServer> raft_server_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_NODE_H
