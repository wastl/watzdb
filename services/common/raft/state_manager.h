#ifndef WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H
#define WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H

#include <libnuraft/nuraft.hxx>
#include <string>
#include <mutex>

namespace watzdb::raft {

class StateManager : public nuraft::state_mgr {
public:
    StateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint = "");

    nuraft::ptr<nuraft::log_store> load_log_store() override;
    nuraft::ptr<nuraft::cluster_config> load_config() override;
    void save_config(const nuraft::cluster_config& config) override;
    void save_state(const nuraft::srv_state& state) override;
    nuraft::ptr<nuraft::srv_state> read_state() override;
    nuraft::int32 server_id() override;
    void system_exit(const int exit_code) override;

private:
    nuraft::int32 srv_id_;
    std::string endpoint_;
    std::string seed_endpoint_;
    nuraft::ptr<nuraft::cluster_config> my_config_;
    nuraft::ptr<nuraft::srv_state> my_state_;
    nuraft::ptr<nuraft::log_store> log_store_;
    mutable std::mutex config_lock_;
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H
