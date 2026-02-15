#ifndef WATZDB_WATZMANN_RAFT_H
#define WATZDB_WATZMANN_RAFT_H

#include <libnuraft/nuraft.hxx>
#include <libnuraft/asio_service.hxx>
#include "absl/log/log.h"
#include "raft.pb.h"
#include "watzmann_service.h"
#include "services/common/system_info.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <iostream>
#include <map>
#include <mutex>
#include <atomic>

namespace watzdb {

class WatzmannStateMachine : public nuraft::state_machine {
public:
    WatzmannStateMachine(WatzmannServiceImpl* service, prometheus::Registry* reg) : service_(service) {
        if (reg) {
            auto& family = prometheus::BuildCounter().Name("watzmann_raft_elections_total").Help("Total Watzmann RAFT leadership elections").Register(*reg);
            election_counter_ = &family;
        
            auto& role_family = prometheus::BuildCounter().Name("watzmann_raft_role_changes_total").Help("Watzmann RAFT role changes").Register(*reg);
            role_change_counter_ = &role_family;
        }
    }

    void set_service(WatzmannServiceImpl* service) { service_ = service; }

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        VLOG(1) << "WatzmannStateMachine committing log_idx=" << log_idx;
        RaftLogEntry entry;
        if (!entry.ParseFromArray(data.data(), data.size())) {
            LOG(ERROR) << "WatzmannStateMachine: Failed to parse raft log entry at index " << log_idx;
            return nullptr;
        }

        if (service_) {
            if (entry.type() == RaftLogEntry::REGISTER) {
                VLOG(1) << "WatzmannStateMachine: Applying RegisterWatzlet for " << entry.register_request().address();
                service_->ApplyRegister(entry.register_request());
            } else if (entry.type() == RaftLogEntry::REGISTER_WATZUP) {
                VLOG(1) << "WatzmannStateMachine: Applying RegisterWatzup for " << entry.register_watzup_request().address();
                service_->ApplyRegisterWatzup(entry.register_watzup_request());
            }
        } else {
            LOG(WARNING) << "WatzmannStateMachine: service not set, skipping commit of log_idx=" << log_idx;
        }

        last_committed_idx_ = log_idx;
        return nullptr;
    }

    nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        return nullptr;
    }

    void rollback(const nuraft::ulong log_idx, nuraft::buffer& data) override {}
    void save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override {}
    bool apply_snapshot(nuraft::snapshot& s) override { return true; }
    int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override { return 0; }
    nuraft::ptr<nuraft::snapshot> last_snapshot() override { return nullptr; }
    nuraft::ulong last_commit_index() override { return last_committed_idx_; }
    void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override {}

    void on_role_change(nuraft::srv_role role) {
        std::string role_str = "unknown";
        if (role == nuraft::srv_role::leader) {
            role_str = "leader";
            election_count_++;
            SystemInfo::Get().AddRaftEvent("Became LEADER");
        }
        else if (role == nuraft::srv_role::follower) {
            role_str = "follower";
            SystemInfo::Get().AddRaftEvent("Became FOLLOWER");
        }
        else if (role == nuraft::srv_role::candidate) {
            role_str = "candidate";
            SystemInfo::Get().AddRaftEvent("Became CANDIDATE");
        }

        auto status = SystemInfo::Get().GetRaftStatus();
        status.role = role_str;
        status.election_count = election_count_;
        SystemInfo::Get().UpdateRaftStatus(status);

        if (this && role_change_counter_) {
            role_change_counter_->Add({{"new_role", role_str}}).Increment();
            if (role == nuraft::srv_role::leader && election_counter_) {
                election_counter_->Add({}).Increment();
            }
        }
    }

private:
    WatzmannServiceImpl* service_;
    std::atomic<uint64_t> last_committed_idx_{0};
    std::atomic<int> election_count_{0};
    prometheus::Family<prometheus::Counter>* election_counter_{nullptr};
    prometheus::Family<prometheus::Counter>* role_change_counter_{nullptr};
};

// Re-use log store and state manager concepts or just use the same ones if generic enough.
// Since WatzdbLogStore and WatzdbStateManager in raft_stuff.h are mostly generic (except naming),
// let's define similar ones here to avoid cross-service dependencies or move them to common.

class WatzmannLogStore : public nuraft::log_store {
public:
    WatzmannLogStore() {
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
        // VLOG(2) << "WatzmannLogStore appending index=" << idx << " term=" << entry->get_term();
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

class WatzmannStateManager : public nuraft::state_mgr {
public:
    WatzmannStateManager(int srv_id, const std::string& endpoint)
        : srv_id_(srv_id), endpoint_(endpoint) {
        my_config_ = nuraft::cs_new<nuraft::cluster_config>();
        my_state_ = nuraft::cs_new<nuraft::srv_state>();
    }

    nuraft::ptr<nuraft::log_store> load_log_store() override {
        if (!log_store_) log_store_ = nuraft::cs_new<WatzmannLogStore>();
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

} // namespace watzdb

#endif
