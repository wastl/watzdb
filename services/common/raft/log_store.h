#ifndef WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H
#define WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H

#include <libnuraft/nuraft.hxx>
#include <map>
#include <mutex>

namespace watzdb::raft {

class LogStore : public nuraft::log_store {
public:
    LogStore(int srv_id);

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

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H
