#ifndef WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
#define WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H

#include <libnuraft/nuraft.hxx>
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <atomic>
#include <string>
#include <memory>

namespace watzdb::raft {

class StateMachine : public nuraft::state_machine {
public:
    StateMachine(std::shared_ptr<prometheus::Registry> reg, const std::string& name);
    virtual ~StateMachine() = default;

    nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;
    void rollback(const nuraft::ulong log_idx, nuraft::buffer& data) override;
    void save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;
    bool apply_snapshot(nuraft::snapshot& s) override;
    int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;
    nuraft::ptr<nuraft::snapshot> last_snapshot() override;
    nuraft::ulong last_commit_index() override;
    void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override;

    void on_role_change(nuraft::srv_role role);

protected:
    std::shared_ptr<prometheus::Registry> registry_;
    std::string name_;
    std::atomic<uint64_t> last_committed_idx_{0};
    std::atomic<int> election_count_{0};
    prometheus::Family<prometheus::Counter>* election_counter_{nullptr};
    prometheus::Family<prometheus::Counter>* role_change_counter_{nullptr};
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
