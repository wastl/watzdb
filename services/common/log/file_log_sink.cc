#include "services/common/log/file_log_sink.h"
#include <filesystem>

namespace watzdb {

FileLogSink::FileLogSink(const std::string& log_path) : log_path_(log_path) {
    std::filesystem::path p(log_path);
    if (p.has_parent_path()) {
        std::filesystem::create_directories(p.parent_path());
    }
    stream_.open(log_path, std::ios::app);
}

FileLogSink::~FileLogSink() {
    if (stream_.is_open()) {
        stream_.close();
    }
}

void FileLogSink::Send(const absl::LogEntry& entry) {
    if (stream_.is_open()) {
        stream_ << entry.text_message_with_prefix() << std::endl;
    }
}

} // namespace watzdb
