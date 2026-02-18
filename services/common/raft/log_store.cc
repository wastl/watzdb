#include "log_store.h"
#include <mutex>
#include "absl/log/log.h"
#include <filesystem>

namespace watzdb::raft {

LogStore::LogStore(const std::string& log_path)
    : log_path_(log_path) {
    if (!log_path_.empty()) {
        load_from_disk();
    }
}

void LogStore::load_from_disk() {
    if (log_path_.empty() || !std::filesystem::exists(log_path_)) return;

    std::ifstream is(log_path_, std::ios::binary);
    if (!is) {
        LOG(ERROR) << "Failed to open log file for reading: " << log_path_;
        return;
    }

    while (is.peek() != EOF) {
        nuraft::ulong index;
        nuraft::ulong term;
        nuraft::log_val_type type;
        size_t data_size;

        is.read(reinterpret_cast<char*>(&index), sizeof(index));
        is.read(reinterpret_cast<char*>(&term), sizeof(term));
        is.read(reinterpret_cast<char*>(&type), sizeof(type));
        is.read(reinterpret_cast<char*>(&data_size), sizeof(data_size));

        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(data_size);
        is.read(reinterpret_cast<char*>(buf->data()), data_size);

        nuraft::ptr<nuraft::log_entry> entry = nuraft::cs_new<nuraft::log_entry>(term, buf, type);
        logs_[index] = entry;
    }
    LOG(INFO) << "Loaded " << logs_.size() << " log entries from " << log_path_;
}

void LogStore::append_to_disk(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
    if (log_path_.empty()) return;

    std::ofstream os(log_path_, std::ios::binary | std::ios::app);
    if (!os) {
        LOG(ERROR) << "Failed to open log file for appending: " << log_path_;
        return;
    }

    nuraft::ulong term = entry->get_term();
    nuraft::log_val_type type = entry->get_val_type();
    size_t data_size = entry->get_buf().size();

    os.write(reinterpret_cast<const char*>(&index), sizeof(index));
    os.write(reinterpret_cast<const char*>(&term), sizeof(term));
    os.write(reinterpret_cast<const char*>(&type), sizeof(type));
    os.write(reinterpret_cast<const char*>(&data_size), sizeof(data_size));
    os.write(reinterpret_cast<const char*>(entry->get_buf().data()), data_size);
    os.flush();
}

void LogStore::rewrite_disk() {
    if (log_path_.empty()) return;

    std::ofstream os(log_path_, std::ios::binary | std::ios::trunc);
    if (!os) {
        LOG(ERROR) << "Failed to open log file for rewriting: " << log_path_;
        return;
    }

    for (auto const& [index, entry] : logs_) {
        nuraft::ulong term = entry->get_term();
        nuraft::log_val_type type = entry->get_val_type();
        size_t data_size = entry->get_buf().size();

        os.write(reinterpret_cast<const char*>(&index), sizeof(index));
        os.write(reinterpret_cast<const char*>(&term), sizeof(term));
        os.write(reinterpret_cast<const char*>(&type), sizeof(type));
        os.write(reinterpret_cast<const char*>(&data_size), sizeof(data_size));
        os.write(reinterpret_cast<const char*>(entry->get_buf().data()), data_size);
    }
    os.flush();
}

nuraft::ulong LogStore::next_slot() const {
    std::lock_guard<std::mutex> lock(logs_lock_);
    if (logs_.empty()) return 1;
    return logs_.rbegin()->first + 1;
}

nuraft::ulong LogStore::start_index() const {
    std::lock_guard<std::mutex> lock(logs_lock_);
    if (logs_.empty()) return 1;
    return logs_.begin()->first;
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
    append_to_disk(idx, entry);
    return idx;
}

void LogStore::write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(logs_lock_);
    auto it = logs_.lower_bound(index);
    logs_.erase(it, logs_.end());
    logs_[index] = entry;
    rewrite_disk();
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
    std::lock_guard<std::mutex> lock(logs_lock_);
    if (logs_.empty()) return true;

    // Erase all entries with index <= last_log_index
    auto it_end = logs_.upper_bound(last_log_index);
    if (it_end == logs_.begin()) {
        // Nothing to compact
        return true;
    }
    logs_.erase(logs_.begin(), it_end);

    // Rewrite disk file if using persistence
    rewrite_disk();
    return true;
}

bool LogStore::flush() {
    return true;
}

} // namespace watzdb::raft
