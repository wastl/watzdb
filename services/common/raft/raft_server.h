#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_SERVER_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_SERVER_H

#include <libnuraft/nuraft.hxx>
#include <libnuraft/asio_service.hxx>
#include "services/common/system_info.h"
#include <prometheus/registry.h>
#include <string>
#include <memory>
#include <functional>

#include "state_manager.h"
#include "state_machine.h"

namespace watzdb::raft {

class RaftServer {
public:
    RaftServer(int srv_id, const std::string& endpoint, nuraft::ptr<nuraft::state_machine> sm, std::shared_ptr<prometheus::Registry> reg, const std::string& name, const std::string& seed_endpoint = "");
    virtual ~RaftServer();

    void UpdateParticipants();
    void UpdateStatus();
    void SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb);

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
