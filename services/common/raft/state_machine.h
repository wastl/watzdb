#ifndef WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
#define WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H

#include <libnuraft/nuraft.hxx>
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <atomic>
#include <string>
#include <memory>
#include <mutex>

namespace watzdb::raft {
    /**
     * @brief Base class for NuRaft state machine.
     *
     * Handles snapshotting and provides a base for application-specific
     * state machine logic.
     */
    class StateMachine : public nuraft::state_machine {
    public:
        /**
         * @brief Construct a new StateMachine.
         * @param reg Prometheus registry for metrics.
         * @param name Name used for metrics labels.
         */
        StateMachine(std::shared_ptr<prometheus::Registry> reg, const std::string& name);

        virtual ~StateMachine() = default;

        /** @brief NuRaft callback before committing. */
        nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong log_idx, nuraft::buffer& data) override;

        /** @brief NuRaft callback to rollback an uncommitted entry. */
        void rollback(const nuraft::ulong log_idx, nuraft::buffer& data) override;

        /** @brief NuRaft callback to save snapshot data. */
        void save_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;

        /** @brief NuRaft callback to apply a snapshot. */
        bool apply_snapshot(nuraft::snapshot& s) override;

        /** @brief NuRaft callback to read snapshot data. */
        int read_snapshot_data(nuraft::snapshot& s, const nuraft::ulong offset, nuraft::buffer& data) override;

        /** @brief Get the last snapshot. */
        nuraft::ptr<nuraft::snapshot> last_snapshot() override;

        /** @brief Get the last committed index. */
        nuraft::ulong last_commit_index() override;

        /** @brief Create a new snapshot. */
        void create_snapshot(nuraft::snapshot& s, nuraft::async_result<bool>::handler_type& when_done) override;

        /** @brief Callback for role changes. */
        void on_role_change(nuraft::srv_role role);

    protected:
        std::shared_ptr<prometheus::Registry> registry_;
        std::string name_;
        std::atomic<uint64_t> last_committed_idx_{0};
        std::atomic<int> election_count_{0};
        prometheus::Family<prometheus::Counter>* election_counter_{nullptr};
        prometheus::Family<prometheus::Counter>* role_change_counter_{nullptr};
        nuraft::ptr<nuraft::snapshot> last_snapshot_{nullptr};
        mutable std::mutex snapshot_lock_;
    };
} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_STATE_MACHINE_H
