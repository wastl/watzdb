#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H

#include <string>
#include <vector>

namespace watzdb {

struct RaftEvent {
    std::string time;
    std::string event;
};

struct RaftStatus {
    int term = 0;
    int commit_index = 0;
    int election_count = 0;
    std::string role;
    std::vector<RaftEvent> events;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H
