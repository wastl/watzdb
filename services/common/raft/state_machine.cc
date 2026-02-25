#include "state_machine.h"
#include <iomanip>
#include <sstream>

namespace watzdb::raft {
    StateMachine::StateMachine(std::shared_ptr<prometheus::Registry> reg, const std::string& name)
        : registry_(reg), name_(name) {
        if (registry_) {
            election_counter_ = &prometheus::BuildCounter()
                                 .Name("raft_election_total")
                                 .Help("Total number of raft elections")
                                 .Labels({{"name", name_}})
                                 .Register(*registry_);
            role_change_counter_ = &prometheus::BuildCounter()
                                    .Name("raft_role_change_total")
                                    .Help("Total number of raft role changes")
                                    .Labels({{"name", name_}})
                                    .Register(*registry_);
        }
    }

    nuraft::ptr<nuraft::buffer> StateMachine::pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) {
        return nullptr;
    }

    void StateMachine::rollback(const nuraft::ulong log_idx, nuraft::buffer& data) {
    }

    void StateMachine::save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) {
    }

    bool StateMachine::apply_snapshot(nuraft::snapshot& s) {
        return true;
    }

    int StateMachine::read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) {
        return 0;
    }

    nuraft::ptr<nuraft::snapshot> StateMachine::last_snapshot() {
        std::lock_guard<std::mutex> lk(snapshot_lock_);
        return last_snapshot_;
    }

    nuraft::ulong StateMachine::last_commit_index() {
        return last_committed_idx_;
    }

    void StateMachine::create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) {
        if (when_done) {
            nuraft::ptr<std::exception> err;
            bool res = true;
            when_done(res, err);
        }
    }

    void StateMachine::on_role_change(nuraft::srv_role role) {
        if (role_change_counter_) {
            role_change_counter_->Add({}).Increment();
        }
        if (role == nuraft::srv_role::leader) {
            if (election_counter_) {
                election_counter_->Add({}).Increment();
            }
        }
    }
} // namespace watzdb::raft
