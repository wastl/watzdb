#ifndef WATZDB_SERVICES_COMMON_LOG_FILE_LOG_SINK_H
#define WATZDB_SERVICES_COMMON_LOG_FILE_LOG_SINK_H

#include <string>
#include <fstream>
#include "absl/log/log_sink.h"
#include "absl/log/log_entry.h"

namespace watzdb {

/**
 * @brief An absl::LogSink that writes to a specific file.
 * Used for access and error logs.
 */
class FileLogSink : public absl::LogSink {
public:
    explicit FileLogSink(const std::string& log_path);
    ~FileLogSink() override;

    void Send(const absl::LogEntry& entry) override;

private:
    std::string log_path_;
    std::ofstream stream_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_LOG_FILE_LOG_SINK_H
