#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_SERVER_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_SERVER_H

#include <libnuraft/nuraft.hxx>
#include <libnuraft/asio_service.hxx>
#include "services/common/system_info.h"
#include <prometheus/registry.h>
#include <string>
#include <memory>
#include <functional>

#include "raft_config.h"
#include "state_manager.h"
#include "state_machine.h"

namespace watzdb::raft {

/**
 * @brief Wrapper around NuRaft's raft_server.
 * 
 * Handles the NuRaft lifecycle, including network setup (using asio),
 * state management, and callback registration.
 */
class RaftServer {
public:
    /**
     * @brief Construct and start a new RAFT server.
     * @param config RAFT configuration.
     * @param sm NuRaft state machine implementation.
     */
    RaftServer(const RaftConfig& config, nuraft::ptr<nuraft::state_machine> sm);
    virtual ~RaftServer();

    /**
     * @brief Update the list of cluster participants in SystemInfo.
     */
    void UpdateParticipants();

    /**
     * @brief Fetch current RAFT status and update RaftStatusManager.
     */
    void UpdateStatus();

    /**
     * @brief Set a callback for RAFT role changes (e.g., FOLLOWER to LEADER).
     * @param cb The callback function.
     */
    void SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb);

    /**
     * @brief Get the underlying NuRaft raft_server instance.
     * @return NuRaft raft_server pointer.
     */
    nuraft::ptr<nuraft::raft_server> GetRaftInstance();

protected:
    int srv_id_;
    std::string endpoint_;
    std::string name_;
    std::shared_ptr<prometheus::Registry> registry_;
    nuraft::ptr<nuraft::state_machine> sm_;
    nuraft::ptr<StateManager> smgr_;
    nuraft::ptr<nuraft::asio_service> asio_svc_;
    
    nuraft::ptr<nuraft::rpc_listener> listener_;
    nuraft::ptr<nuraft::rpc_client_factory> client_factory_;
    nuraft::ptr<nuraft::delayed_task_scheduler> scheduler_;
    nuraft::ptr<nuraft::logger> logger_ptr_;
    nuraft::ptr<nuraft::state_mgr> smgr_ptr_;

    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::function<void(nuraft::srv_role)> role_change_cb_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_SERVER_H
