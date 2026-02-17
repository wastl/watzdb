#pragma once

#include "libnuraft/logger.hxx"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include <string>
#include <cstddef>

namespace leveldb_raft {

// A simple NuRaft logger that forwards logs to Abseil logging.
class AbslNuRaftLogger : public nuraft::logger {
public:
    AbslNuRaftLogger() = default;
    explicit AbslNuRaftLogger(int level) : level_(level) {}

    void set_level(int l) override { level_ = l; }
    int get_level() override { return level_; }

    // Deprecated helpers forward to put_details with best-effort mapping.
    void debug(const std::string& log_line) override { put_details(5, __FILE__, __func__, __LINE__, log_line); }
    void info(const std::string& log_line) override { put_details(4, __FILE__, __func__, __LINE__, log_line); }
    void warn(const std::string& log_line) override { put_details(3, __FILE__, __func__, __LINE__, log_line); }
    void err(const std::string& log_line) override { put_details(2, __FILE__, __func__, __LINE__, log_line); }

    void put_details(int level,
                     const char* source_file,
                     const char* func_name,
                     size_t line_number,
                     const std::string& log_line) override {
        // Respect level threshold (NuRaft: smaller means more severe)
        if (level > level_) return;

        // Map NuRaft level to Abseil severity.
        // NuRaft: Trace=6, Debug=5, Info=4, Warning=3, Error=2, Fatal=1
        switch (level) {
            case 6: // Trace
                VLOG(1).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
            case 5: // Debug
                VLOG(0).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
            case 4: // Info
                LOG(INFO).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
            case 3: // Warning
                LOG(WARNING).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
            case 2: // Error
                LOG(ERROR).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
            case 1: // Fatal
            default:
                // NuRaft sometimes logs level=1 for severe but survivable conditions in ASIO transport.
                // Do not abort the process; log as ERROR instead to avoid crashes.
                LOG(ERROR).AtLocation(source_file, line_number) << FormatPrefix(level, func_name) << log_line;
                break;
        }
    }

private:
    static std::string FormatPrefix(int level,
                                    const char* func_name) {
        return absl::StrFormat("[NuRaft l=%d %s] ", level, func_name);
    }

    int level_ = 6; // default to the most verbose
};

} // namespace leveldb_raft
