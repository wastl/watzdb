#include "state_manager.h"
#include "log_store.h"

namespace watzdb::raft {

StateManager::StateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint, const std::string& log_path)
    : srv_id_(srv_id), endpoint_(endpoint), seed_endpoint_(seed_endpoint), log_path_(log_path) {
    my_config_ = nuraft::cs_new<nuraft::cluster_config>();
    if (srv_id == 1) {
        my_config_->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, endpoint));
    }
}

nuraft::ptr<nuraft::log_store> StateManager::load_log_store() {
    if (!log_store_) log_store_ = nuraft::cs_new<LogStore>(srv_id_, log_path_);
    return log_store_;
}

nuraft::ptr<nuraft::cluster_config> StateManager::load_config() {
    std::lock_guard<std::mutex> lock(config_lock_);
    return my_config_;
}

void StateManager::save_config(const nuraft::cluster_config& config) {
    std::lock_guard<std::mutex> lock(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = config.serialize();
    my_config_ = nuraft::cluster_config::deserialize(*buf);
}

void StateManager::save_state(const nuraft::srv_state& state) {
    std::lock_guard<std::mutex> lock(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = state.serialize();
    my_state_ = nuraft::srv_state::deserialize(*buf);
}

nuraft::ptr<nuraft::srv_state> StateManager::read_state() {
    std::lock_guard<std::mutex> lock(config_lock_);
    return my_state_;
}

nuraft::int32 StateManager::server_id() {
    return srv_id_;
}

void StateManager::system_exit(const int exit_code) {}

} // namespace watzdb::raft
