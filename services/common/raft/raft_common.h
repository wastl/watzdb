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
    GenericLogStore(int srv_id);

    nuraft::ulong next_slot() const override;
    nuraft::ulong start_index() const override;
    nuraft::ptr<nuraft::log_entry> last_entry() const override;
    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override;
    void write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) override;
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(nuraft::ulong start, nuraft::ulong end) override;
    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override;
    nuraft::ulong term_at(nuraft::ulong index) override;
    nuraft::ptr<nuraft::buffer> pack(nuraft::ulong index, nuraft::int32 cnt) override;
    void apply_pack(nuraft::ulong index, nuraft::buffer& pack) override;
    bool compact(nuraft::ulong last_log_index) override;
    bool flush() override;

private:
    int srv_id_;
    mutable std::mutex logs_lock_;
    std::map<uint64_t, nuraft::ptr<nuraft::log_entry>> logs_;
};

class GenericStateManager : public nuraft::state_mgr {
public:
    GenericStateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint = "");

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

class GenericStateMachine : public nuraft::state_machine {
public:
    GenericStateMachine(std::shared_ptr<prometheus::Registry> reg, const std::string& name);
    virtual ~GenericStateMachine() = default;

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

class RaftServerBase {
public:
    RaftServerBase(int srv_id, const std::string& endpoint, nuraft::ptr<nuraft::state_machine> sm, std::shared_ptr<prometheus::Registry> reg, const std::string& name, const std::string& seed_endpoint = "");
    virtual ~RaftServerBase();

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
    nuraft::ptr<GenericStateManager> smgr_;
    nuraft::ptr<nuraft::asio_service> asio_svc_;
    
    // Maintain these casted pointers to avoid double-free and ensure type safety
    nuraft::ptr<nuraft::rpc_listener> listener_;
    nuraft::ptr<nuraft::rpc_client_factory> client_factory_;
    nuraft::ptr<nuraft::delayed_task_scheduler> scheduler_;
    nuraft::ptr<nuraft::logger> logger_ptr_;
    nuraft::ptr<nuraft::state_mgr> smgr_ptr_;

    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::function<void(nuraft::srv_role)> role_change_cb_;
};

} // namespace watzdb

#endif
