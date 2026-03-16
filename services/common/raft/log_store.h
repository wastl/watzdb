#ifndef WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H
#define WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H

#include <libnuraft/nuraft.hxx>
#include <map>
#include <mutex>
#include <fstream>
#include <vector>

namespace watzdb::raft {

/**
 * @brief NuRaft log store implementation with optional disk persistence.
 * 
 * Stores log entries in an in-memory map for fast access.
 * If log_path is provided, entries are also persisted to disk.
 */
class LogStore : public nuraft::log_store {
public:
    /**
     * @brief Construct a new LogStore.
     * @param srv_id ID of this server.
     * @param log_path Path to the log file on disk (optional).
     */
    LogStore(const std::string& log_path = "");
    ~LogStore() override = default;

    /** @brief Get the index for the next log entry. */
    nuraft::ulong next_slot() const override;
    /** @brief Get the index of the first log entry. */
    nuraft::ulong start_index() const override;
    /** @brief Get the last log entry. */
    nuraft::ptr<nuraft::log_entry> last_entry() const override;
    /** @brief Append a new log entry. */
    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override;
    /** @brief Overwrite log entries starting from index. */
    void write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) override;
    /** @brief Get multiple log entries in range [start, end). */
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(nuraft::ulong start, nuraft::ulong end) override;
    /** @brief Get log entry at index. */
    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override;
    /** @brief Get the term of the log entry at index. */
    nuraft::ulong term_at(nuraft::ulong index) override;
    /** @brief Pack log entries for snapshotting (currently not implemented). */
    nuraft::ptr<nuraft::buffer> pack(nuraft::ulong index, nuraft::int32 cnt) override;
    /** @brief Apply a pack of log entries (currently not implemented). */
    void apply_pack(nuraft::ulong index, nuraft::buffer& pack) override;
    /** @brief Compact the log up to last_log_index (currently a no-op). */
    bool compact(nuraft::ulong last_log_index) override;
    /** @brief Flush changes to stable storage. */
    bool flush() override;

private:
    void load_from_disk();
    void append_to_disk(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry);
    void rewrite_disk();

    std::string log_path_;
    mutable std::mutex logs_lock_;
    std::map<uint64_t, nuraft::ptr<nuraft::log_entry>> logs_;
    // Tracks the highest compacted index so start_index() and next_slot()
    // return correct values even when logs_ is empty after compaction.
    nuraft::ulong start_index_{1};
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_LOG_STORE_H
