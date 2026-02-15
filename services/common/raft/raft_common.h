#ifndef WATZDB_SERVICES_COMMON_RAFT_COMMON_H
#define WATZDB_SERVICES_COMMON_RAFT_COMMON_H

#include <libnuraft/nuraft.hxx>
#include <libnuraft/asio_service.hxx>
#include "services/common/system_info.h"
#include "services/common/absl_nuraft_logger.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <map>
#include <mutex>
#include <atomic>
#include <string>

namespace watzdb {

class GenericLogStore : public nuraft::log_store {
public:
    GenericLogStore() {
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(sizeof(uint64_t));
        logs_[0] = nuraft::cs_new<nuraft::log_entry>(0, buf);
    }

    nuraft::ulong next_slot() const override {
        std::lock_guard<std::mutex> l(logs_lock_);
        if (logs_.empty()) return 1;
        return logs_.rbegin()->first + 1;
    }

    nuraft::ulong start_index() const override { return 1; }

    nuraft::ptr<nuraft::log_entry> last_entry() const override {
        std::lock_guard<std::mutex> l(logs_lock_);
        if (logs_.empty()) return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(0));
        return logs_.rbegin()->second;
    }

    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override {
        std::lock_guard<std::mutex> l(logs_lock_);
        nuraft::ulong idx = logs_.empty() ? 1 : logs_.rbegin()->first + 1;
        logs_[idx] = entry;
        return idx;
    }

    void write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) override {
        std::lock_guard<std::mutex> l(logs_lock_);
        logs_[index] = entry;
        auto it = logs_.upper_bound(index);
        logs_.erase(it, logs_.end());
    }

    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(nuraft::ulong start, nuraft::ulong end) override {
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

    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override {
        std::lock_guard<std::mutex> l(logs_lock_);
        auto it = logs_.find(index);
        return (it == logs_.end()) ? nullptr : it->second;
    }

    nuraft::ulong term_at(nuraft::ulong index) override {
        std::lock_guard<std::mutex> l(logs_lock_);
        auto it = logs_.find(index);
        return (it == logs_.end()) ? 0 : it->second->get_term();
    }

    nuraft::ptr<nuraft::buffer> pack(nuraft::ulong index, nuraft::int32 cnt) override { return nullptr; }
    void apply_pack(nuraft::ulong index, nuraft::buffer& pack) override {}
    bool compact(nuraft::ulong last_log_index) override { return true; }
    bool flush() override { return true; }

private:
    mutable std::mutex logs_lock_;
    std::map<uint64_t, nuraft::ptr<nuraft::log_entry>> logs_;
};

class GenericStateManager : public nuraft::state_mgr {
public:
    GenericStateManager(int srv_id, const std::string& endpoint)
        : srv_id_(srv_id), endpoint_(endpoint) {
        my_config_ = nuraft::cs_new<nuraft::cluster_config>();
        my_state_ = nuraft::cs_new<nuraft::srv_state>();
    }

    nuraft::ptr<nuraft::log_store> load_log_store() override {
        if (!log_store_) log_store_ = nuraft::cs_new<GenericLogStore>();
        return log_store_;
    }

    nuraft::ptr<nuraft::cluster_config> load_config() override {
        std::lock_guard<std::mutex> l(config_lock_);
        if (my_config_->get_servers().empty()) {
            auto initial_config = nuraft::cs_new<nuraft::cluster_config>();
            initial_config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(srv_id_, endpoint_));
            return initial_config;
        }
        return my_config_;
    }

    void save_config(const nuraft::cluster_config& config) override {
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

    void save_state(const nuraft::srv_state& state) override {
        std::lock_guard<std::mutex> l(config_lock_);
        nuraft::ptr<nuraft::buffer> buf = state.serialize();
        my_state_ = nuraft::srv_state::deserialize(*buf);
    }

    nuraft::ptr<nuraft::srv_state> read_state() override {
        std::lock_guard<std::mutex> l(config_lock_);
        return my_state_;
    }
    nuraft::int32 server_id() override { return srv_id_; }
    void system_exit(const int exit_code) override {}

private:
    nuraft::int32 srv_id_;
    std::string endpoint_;
    nuraft::ptr<nuraft::cluster_config> my_config_;
    nuraft::ptr<nuraft::srv_state> my_state_;
    nuraft::ptr<nuraft::log_store> log_store_;
    mutable std::mutex config_lock_;
};

class RaftServerBase {
public:
    RaftServerBase(int srv_id, const std::string& endpoint, nuraft::ptr<nuraft::state_machine> sm, prometheus::Registry* reg, const std::string& name)
        : srv_id_(srv_id), endpoint_(endpoint), sm_(sm), name_(name) {
        
        smgr_ = nuraft::cs_new<GenericStateManager>(srv_id, endpoint);
        
        nuraft::raft_params params;
        params.heart_beat_interval_ = 500;
        params.election_timeout_lower_bound_ = 1000;
        params.election_timeout_upper_bound_ = 2000;

        nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>();
        nuraft::asio_service::options asio_opts;
        asio_opts.thread_pool_size_ = 1;
        asio_opts.worker_start_ = [](uint32_t) {
#ifdef __linux__
            cpu_set_t cpuset;
            CPU_ZERO(&cpuset);
            for (int i = 0; i < std::thread::hardware_concurrency(); ++i) {
                CPU_SET(i, &cpuset);
            }
            pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#endif
        };
        asio_svc_ = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);
        
        nuraft::ptr<nuraft::rpc_listener> listener(dynamic_cast<nuraft::rpc_listener*>(asio_svc_.get()));
        nuraft::ptr<nuraft::rpc_client_factory> client_factory(dynamic_cast<nuraft::rpc_client_factory*>(asio_svc_.get()));
        nuraft::ptr<nuraft::delayed_task_scheduler> scheduler(dynamic_cast<nuraft::delayed_task_scheduler*>(asio_svc_.get()));
        nuraft::ptr<nuraft::logger> logger_ptr(dynamic_cast<nuraft::logger*>(logger.get()));
        nuraft::ptr<nuraft::state_mgr> smgr_ptr(dynamic_cast<nuraft::state_mgr*>(smgr_.get()));

        ctx_ = nuraft::cs_new<nuraft::context>(
            smgr_ptr,
            sm_,
            listener,
            logger_ptr,
            client_factory,
            scheduler,
            params);

        raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx_.get());
        
        ctx_->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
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
            } else if ((int)type == 3) { // BecomeCandidate
                SystemInfo::Get().AddRaftEvent("Became CANDIDATE");
                auto status = SystemInfo::Get().GetRaftStatus();
                status.role = "candidate";
                SystemInfo::Get().UpdateRaftStatus(status);
                if (role_change_cb_) role_change_cb_(nuraft::srv_role::candidate);
            }

            UpdateParticipants();
            return nuraft::cb_func::Ok;
        });
    }

    virtual ~RaftServerBase() {
        if (raft_instance_) raft_instance_->shutdown();
    }

    void UpdateParticipants() {
        if (raft_instance_) {
            auto leader_id = raft_instance_->get_leader();
            auto config = smgr_ ? smgr_->load_config() : nullptr;
            if (config) {
                // Keep track of current config endpoints to remove ones that are gone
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
                
                // Cleanup participants that are no longer in the RAFT config
                auto participants = SystemInfo::Get().GetRaftParticipants();
                for (auto const& [addr, p] : participants) {
                    if (current_endpoints.find(addr) == current_endpoints.end()) {
                        // SystemInfo doesn't have RemoveRaftParticipant, but we could add it
                        // For now, let's just make sure we always update.
                    }
                }
            }
        }
    }

    void UpdateStatus() {
        if (raft_instance_) {
            auto status = SystemInfo::Get().GetRaftStatus();
            status.term = raft_instance_->get_term();
            status.commit_index = raft_instance_->get_committed_log_idx();
            SystemInfo::Get().UpdateRaftStatus(status);
            
            // Re-assert our own info to make sure it's always there
            auto participants = SystemInfo::Get().GetRaftParticipants();
            SystemInfo::RaftParticipant me;
            if (participants.find(endpoint_) != participants.end()) {
                me = participants[endpoint_];
            }
            me.raft_addr = endpoint_;
            // We should ideally have access to other ports here, 
            // but SystemInfo already has them from server initialization.
            SystemInfo::Get().AddRaftParticipant(endpoint_, me);

            UpdateParticipants();
        }
    }

    void SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb) {
        role_change_cb_ = cb;
    }

    nuraft::ptr<nuraft::raft_server> GetRaftInstance() { return raft_instance_; }

protected:
    int srv_id_;
    std::string endpoint_;
    std::string name_;
    nuraft::ptr<nuraft::state_machine> sm_;
    nuraft::ptr<GenericStateManager> smgr_;
    nuraft::ptr<nuraft::asio_service> asio_svc_;
    nuraft::ptr<nuraft::context> ctx_;
    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::function<void(nuraft::srv_role)> role_change_cb_;
};

} // namespace watzdb

#endif
