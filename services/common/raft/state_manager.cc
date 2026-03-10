#include "state_manager.h"
#include "log_store.h"
#include <fstream>
#include <filesystem>
#include "absl/log/log.h"

namespace watzdb::raft {

StateManager::StateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint, const std::string& log_path)
    : srv_id_(srv_id), endpoint_(endpoint), seed_endpoint_(seed_endpoint), log_path_(log_path) {
    my_config_ = nuraft::cs_new<nuraft::cluster_config>();
    
    // In multi-node tests, we need to ensure nodes can find each other.
    // However, if we're not using disk persistence, we only add ourselves initially.
    my_config_->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(srv_id, endpoint));
    
    if (!log_path_.empty()) {
        load_state_from_disk();
    } else if (!seed_endpoint_.empty()) {
        // If we have a seed endpoint and no disk state, it's an indication 
        // that we might want to join a cluster. NuRaft expects the joining 
        // node to start with an empty config or just itself, and then the 
        // leader will add it.
    }
}

void StateManager::load_state_from_disk() {
    std::string config_path = log_path_ + ".config";
    std::string state_path = log_path_ + ".state";

    if (std::filesystem::exists(config_path)) {
        std::ifstream ifs(config_path, std::ios::binary);
        if (ifs) {
            ifs.seekg(0, std::ios::end);
            size_t size = ifs.tellg();
            ifs.seekg(0, std::ios::beg);
            nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size);
            ifs.read((char*)buf->data_begin(), size);
            my_config_ = nuraft::cluster_config::deserialize(*buf);
            LOG(INFO) << "RAFT (" << srv_id_ << "): Loaded cluster config from disk";
        }
    }

    if (std::filesystem::exists(state_path)) {
        std::ifstream ifs(state_path, std::ios::binary);
        if (ifs) {
            ifs.seekg(0, std::ios::end);
            size_t size = ifs.tellg();
            ifs.seekg(0, std::ios::beg);
            nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size);
            ifs.read((char*)buf->data_begin(), size);
            my_state_ = nuraft::srv_state::deserialize(*buf);
            LOG(INFO) << "RAFT (" << srv_id_ << "): Loaded server state from disk (term=" << my_state_->get_term() << ")";
        }
    }
}

nuraft::ptr<nuraft::log_store> StateManager::load_log_store() {
    if (!log_store_) log_store_ = nuraft::cs_new<LogStore>(log_path_);
    return log_store_;
}

nuraft::ptr<nuraft::cluster_config> StateManager::load_config() {
    return my_config_;
}

void StateManager::save_config(const nuraft::cluster_config& config) {
    std::lock_guard lock(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = config.serialize();
    my_config_ = nuraft::cluster_config::deserialize(*buf);
    
    if (!log_path_.empty()) {
        std::string config_path = log_path_ + ".config";
        std::ofstream ofs(config_path, std::ios::binary | std::ios::trunc);
        if (ofs) {
            ofs.write((const char*)buf->data_begin(), buf->size());
            ofs.flush();
        }
    }
}

void StateManager::save_state(const nuraft::srv_state& state) {
    std::lock_guard lock(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = state.serialize();
    my_state_ = nuraft::srv_state::deserialize(*buf);
    
    if (!log_path_.empty()) {
        std::string state_path = log_path_ + ".state";
        std::ofstream ofs(state_path, std::ios::binary | std::ios::trunc);
        if (ofs) {
            ofs.write((const char*)buf->data_begin(), buf->size());
            ofs.flush();
        }
    }
}

nuraft::ptr<nuraft::srv_state> StateManager::read_state() {
    return my_state_;
}

nuraft::int32 StateManager::server_id() {
    return srv_id_;
}

void StateManager::system_exit(const int exit_code) {}

} // namespace watzdb::raft
