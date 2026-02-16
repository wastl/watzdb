#include "log_store.h"
#include <mutex>

namespace watzdb::raft {

LogStore::LogStore(int srv_id) : srv_id_(srv_id) {}

nuraft::ulong LogStore::next_slot() const {
    std::lock_guard<std::mutex> lock(logs_lock_);
    if (logs_.empty()) return 1;
    return logs_.rbegin()->first + 1;
}

nuraft::ulong LogStore::start_index() const {
    return 1;
}

nuraft::ptr<nuraft::log_entry> LogStore::last_entry() const {
    std::lock_guard<std::mutex> lock(logs_lock_);
    if (logs_.empty()) {
        return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(0));
    }
    return logs_.rbegin()->second;
}

nuraft::ulong LogStore::append(nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    nuraft::ulong idx = 1;
    if (!logs_.empty()) idx = logs_.rbegin()->first + 1;
    logs_[idx] = entry;
    return idx;
}

void LogStore::write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    auto it = logs_.lower_bound(index);
    logs_.erase(it, logs_.end());
    logs_[index] = entry;
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> LogStore::log_entries(nuraft::ulong start, nuraft::ulong end) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    auto res = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    for (nuraft::ulong i = start; i < end; ++i) {
        auto it = logs_.find(i);
        if (it != logs_.end()) res->push_back(it->second);
    }
    return res;
}

nuraft::ptr<nuraft::log_entry> LogStore::entry_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    auto it = logs_.find(index);
    if (it != logs_.end()) return it->second;
    return nullptr;
}

nuraft::ulong LogStore::term_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    auto it = logs_.find(index);
    if (it != logs_.end()) return it->second->get_term();
    return 0;
}

nuraft::ptr<nuraft::buffer> LogStore::pack(nuraft::ulong index, nuraft::int32 cnt) {
    return nullptr;
}

void LogStore::apply_pack(nuraft::ulong index, nuraft::buffer& pack) {}

bool LogStore::compact(nuraft::ulong last_log_index) {
    return true;
}

bool LogStore::flush() {
    return true;
}

} // namespace watzdb::raft
