#include "services/common/raft/raft_common.h"
#include <set>
#include "absl/strings/str_format.h"

namespace watzdb {

// ===== GenericLogStore =====
GenericLogStore::GenericLogStore(int srv_id) : srv_id_(srv_id) {
}

nuraft::ulong GenericLogStore::next_slot() const {
    std::lock_guard<std::mutex> l(logs_lock_);
    if (logs_.empty()) return 1;
    return logs_.rbegin()->first + 1;
}

nuraft::ulong GenericLogStore::start_index() const {
    return 1;
}

nuraft::ptr<nuraft::log_entry> GenericLogStore::last_entry() const {
    std::lock_guard<std::mutex> l(logs_lock_);
    if (logs_.empty()) return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(0));
    return logs_.rbegin()->second;
}

nuraft::ulong GenericLogStore::append(nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> l(logs_lock_);
    nuraft::ulong idx = logs_.empty() ? 1 : logs_.rbegin()->first + 1;
    logs_[idx] = entry;
    return idx;
}

void GenericLogStore::write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> l(logs_lock_);
    logs_[index] = entry;
    auto it = logs_.upper_bound(index);
    logs_.erase(it, logs_.end());
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> GenericLogStore::log_entries(nuraft::ulong start, nuraft::ulong end) {
    std::lock_guard<std::mutex> l(logs_lock_);
    auto res = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    for (nuraft::ulong i = start; i < end; ++i) {
        auto it = logs_.find(i);
        if (it != logs_.end()) {
            res->push_back(it->second);
        }
    }
    return res;
}

nuraft::ptr<nuraft::log_entry> GenericLogStore::entry_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> l(logs_lock_);
    auto it = logs_.find(index);
    if (it == logs_.end()) {
        return nullptr;
    }
    return it->second;
}

nuraft::ulong GenericLogStore::term_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> l(logs_lock_);
    auto it = logs_.find(index);
    if (it == logs_.end()) {
        return 0;
    }
    return it->second->get_term();
}

nuraft::ptr<nuraft::buffer> GenericLogStore::pack(nuraft::ulong, nuraft::int32) { return nullptr; }
void GenericLogStore::apply_pack(nuraft::ulong, nuraft::buffer&) {}
bool GenericLogStore::compact(nuraft::ulong) { return true; }
bool GenericLogStore::flush() { return true; }

// ===== GenericStateManager =====
GenericStateManager::GenericStateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint)
    : srv_id_(srv_id), endpoint_(endpoint), seed_endpoint_(seed_endpoint) {
    my_config_ = nuraft::cs_new<nuraft::cluster_config>();
    my_state_ = nuraft::cs_new<nuraft::srv_state>();
}

nuraft::ptr<nuraft::log_store> GenericStateManager::load_log_store() {
    std::lock_guard<std::mutex> l(config_lock_);
    if (!log_store_) log_store_ = nuraft::cs_new<GenericLogStore>(srv_id_);
    return log_store_;
}

nuraft::ptr<nuraft::cluster_config> GenericStateManager::load_config() {
    std::lock_guard<std::mutex> l(config_lock_);
    if (my_config_ && !my_config_->get_servers().empty()) {
        return my_config_;
    }
    
    auto initial_config = nuraft::cs_new<nuraft::cluster_config>();
    if (srv_id_ == 1) {
        initial_config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(srv_id_, endpoint_));
    } else if (!seed_endpoint_.empty()) {
        // If we have a seed endpoint, add node 1 to our initial config.
        // This prevents us from electing ourselves as leader.
        initial_config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, seed_endpoint_));
    }
    return initial_config;
}

void GenericStateManager::save_config(const nuraft::cluster_config& config) {
    std::lock_guard<std::mutex> l(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = config.serialize();
    my_config_ = nuraft::cluster_config::deserialize(*buf);

    SystemInfo::Get().AddRaftEvent("RAFT Configuration updated");
    for (const auto& srv : config.get_servers()) {
        std::string raft_addr = srv->get_endpoint();
        auto participants = SystemInfo::Get().GetRaftParticipants();
        SystemInfo::RaftParticipant p;
        if (participants.find(raft_addr) != participants.end()) {
            p = participants[raft_addr];
        }
        p.raft_addr = raft_addr;
        SystemInfo::Get().AddRaftParticipant(raft_addr, p);
    }
}

void GenericStateManager::save_state(const nuraft::srv_state& state) {
    std::lock_guard<std::mutex> l(config_lock_);
    nuraft::ptr<nuraft::buffer> buf = state.serialize();
    my_state_ = nuraft::srv_state::deserialize(*buf);
}

nuraft::ptr<nuraft::srv_state> GenericStateManager::read_state() {
    std::lock_guard<std::mutex> l(config_lock_);
    return my_state_;
}

nuraft::int32 GenericStateManager::server_id() { return srv_id_; }
void GenericStateManager::system_exit(const int) {}

// ===== GenericStateMachine =====
GenericStateMachine::GenericStateMachine(std::shared_ptr<prometheus::Registry> reg, const std::string& name) : registry_(reg), name_(name) {
    if (registry_) {
        auto& family = prometheus::BuildCounter().Name(name + "_raft_elections_total").Help("Total RAFT leadership elections").Register(*registry_);
        election_counter_ = &family;

        auto& role_family = prometheus::BuildCounter().Name(name + "_raft_role_changes_total").Help("RAFT role changes").Register(*registry_);
        role_change_counter_ = &role_family;
    }
}

nuraft::ptr<nuraft::buffer> GenericStateMachine::pre_commit(const nuraft::ulong, nuraft::buffer&) { return nullptr; }
void GenericStateMachine::rollback(const nuraft::ulong, nuraft::buffer&) {}
void GenericStateMachine::save_snapshot_data(nuraft::snapshot&, const nuraft::ulong, nuraft::buffer&) {}
bool GenericStateMachine::apply_snapshot(nuraft::snapshot&) { return true; }
int GenericStateMachine::read_snapshot_data(nuraft::snapshot&, const nuraft::ulong, nuraft::buffer&) { return 0; }
nuraft::ptr<nuraft::snapshot> GenericStateMachine::last_snapshot() { return nullptr; }
nuraft::ulong GenericStateMachine::last_commit_index() { return last_committed_idx_; }
void GenericStateMachine::create_snapshot(nuraft::snapshot&, nuraft::async_result<bool>::handler_type&) {}

void GenericStateMachine::on_role_change(nuraft::srv_role role) {
    std::string role_str = "unknown";
    if (role == nuraft::srv_role::leader) {
        role_str = "leader";
        election_count_++;
        SystemInfo::Get().AddRaftEvent("Became LEADER");
    } else if (role == nuraft::srv_role::follower) {
        role_str = "follower";
        SystemInfo::Get().AddRaftEvent("Became FOLLOWER");
    } else if (role == nuraft::srv_role::candidate) {
        role_str = "candidate";
        SystemInfo::Get().AddRaftEvent("Became CANDIDATE");
    }

    auto status = SystemInfo::Get().GetRaftStatus();
    status.role = role_str;
    status.election_count = election_count_;
    SystemInfo::Get().UpdateRaftStatus(status);

    if (role_change_counter_) {
        role_change_counter_->Add({{"new_role", role_str}}).Increment();
        if (role == nuraft::srv_role::leader && election_counter_) {
            election_counter_->Add({}).Increment();
        }
    }
}

// ===== RaftServerBase =====
RaftServerBase::RaftServerBase(int srv_id, const std::string& endpoint, nuraft::ptr<nuraft::state_machine> sm, std::shared_ptr<prometheus::Registry> reg, const std::string& name, const std::string& seed_endpoint)
    : srv_id_(srv_id), endpoint_(endpoint), name_(name), registry_(reg), sm_(sm) {

    smgr_ = nuraft::cs_new<GenericStateManager>(srv_id, endpoint, seed_endpoint);
    SystemInfo::Get().SetRaftLogPath("in-memory (NuRaft)");

    nuraft::raft_params params;
    params.heart_beat_interval_ = 500;
    params.election_timeout_lower_bound_ = 2000;
    params.election_timeout_upper_bound_ = 4000;

    nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>(6);
    nuraft::asio_service::options asio_opts;
    asio_svc_ = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);

    size_t colon = endpoint_.find(':');
    int port = (colon != std::string::npos) ? std::stoi(endpoint_.substr(colon + 1)) : 0;

    logger_ptr_ = std::dynamic_pointer_cast<nuraft::logger>(logger);
    listener_ = asio_svc_->create_rpc_listener(port, logger_ptr_);
    client_factory_ = std::dynamic_pointer_cast<nuraft::rpc_client_factory>(asio_svc_);
    scheduler_ = std::dynamic_pointer_cast<nuraft::delayed_task_scheduler>(asio_svc_);
    smgr_ptr_ = std::dynamic_pointer_cast<nuraft::state_mgr>(smgr_);

    nuraft::context* ctx = new nuraft::context(
        smgr_ptr_,
        sm_,
        listener_,
        logger_ptr_,
        client_factory_,
        scheduler_,
        params);

    raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx);

    if (listener_) {
        listener_->listen(raft_instance_);
        LOG(INFO) << "RAFT (" << srv_id_ << "): Started listening on " << endpoint_;
    }

    ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            SystemInfo::Get().AddRaftEvent("Became LEADER");
            auto status = SystemInfo::Get().GetRaftStatus();
            status.role = "leader";
            SystemInfo::Get().UpdateRaftStatus(status);
            if (role_change_cb_) role_change_cb_(nuraft::srv_role::leader);
        } else if (type == nuraft::cb_func::BecomeFollower) {
            SystemInfo::Get().AddRaftEvent("Became FOLLOWER");
            auto status = SystemInfo::Get().GetRaftStatus();
            status.role = "follower";
            SystemInfo::Get().UpdateRaftStatus(status);
            if (role_change_cb_) role_change_cb_(nuraft::srv_role::follower);
        } else if (type == nuraft::cb_func::JoinedCluster) {
            SystemInfo::Get().AddRaftEvent("Joined Cluster");
        } else if (type == nuraft::cb_func::RemovedFromCluster) {
            SystemInfo::Get().AddRaftEvent("Removed from Cluster");
        }

        UpdateParticipants();
        return nuraft::cb_func::Ok;
    });
}

RaftServerBase::~RaftServerBase() {
    if (raft_instance_) {
        raft_instance_->shutdown();
        raft_instance_.reset();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    if (asio_svc_) {
        asio_svc_->stop();
        asio_svc_.reset();
    }
    listener_.reset();
    client_factory_.reset();
    scheduler_.reset();
    logger_ptr_.reset();
    smgr_ptr_.reset();
}

void RaftServerBase::UpdateParticipants() {
    if (raft_instance_) {
        auto leader_id = raft_instance_->get_leader();
        auto config = smgr_ ? smgr_->load_config() : nullptr;
        if (config) {
            std::set<std::string> current_endpoints;
            for (auto& srv : config->get_servers()) {
                std::string raft_addr = srv->get_endpoint();
                current_endpoints.insert(raft_addr);
                auto participants = SystemInfo::Get().GetRaftParticipants();
                SystemInfo::RaftParticipant p;
                if (participants.find(raft_addr) != participants.end()) {
                    p = participants[raft_addr];
                }
                p.raft_addr = raft_addr;
                SystemInfo::Get().AddRaftParticipant(raft_addr, p);
                if (srv->get_id() == leader_id) {
                    SystemInfo::Get().SetRaftLeader(srv->get_endpoint());
                }
            }
        }
    }
}

void RaftServerBase::UpdateStatus() {
    if (raft_instance_) {
        auto status = SystemInfo::Get().GetRaftStatus();
        status.term = raft_instance_->get_term();
        status.commit_index = raft_instance_->get_committed_log_idx();
        if (raft_instance_->is_leader()) status.role = "leader";
        SystemInfo::Get().UpdateRaftStatus(status);

        auto participants = SystemInfo::Get().GetRaftParticipants();
        SystemInfo::RaftParticipant me;
        if (participants.find(endpoint_) != participants.end()) {
            me = participants[endpoint_];
        }
        me.raft_addr = endpoint_;
        if (me.rpc_addr.empty()) {
            for (const auto& port : SystemInfo::Get().GetListeningPorts()) {
                if (port.label == "RPC") me.rpc_addr = absl::StrFormat("localhost:%d", port.port);
                if (port.label == "Web") me.web_url = absl::StrFormat("http://localhost:%d/status", port.port);
                if (port.label == "Prometheus") me.prom_url = absl::StrFormat("http://localhost:%d/metrics", port.port);
            }
        }
        SystemInfo::Get().AddRaftParticipant(endpoint_, me);
        UpdateParticipants();
    }
}

void RaftServerBase::SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb) {
    role_change_cb_ = cb;
}

nuraft::ptr<nuraft::raft_server> RaftServerBase::GetRaftInstance() { return raft_instance_; }

} // namespace watzdb
