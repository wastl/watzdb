#ifndef WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H
#define WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H

#include <string>
#include <fstream>
#include <memory>
#include "absl/log/log_sink.h"
#include "absl/log/log_entry.h"

namespace httplib {
    class Request;
    class Response;
    class Server;
}

namespace watzdb {

/**
 * @brief An absl::LogSink that writes to a specific file.
 * Used for HTTP access and error logs.
 */
class HttpLogSink : public absl::LogSink {
public:
    explicit HttpLogSink(const std::string& log_path);
    ~HttpLogSink() override;

    void Send(const absl::LogEntry& entry) override;

    /**
     * @brief Helper to register a logger function with httplib::Server
     * that routes logs to this sink.
     */
    static void Register(httplib::Server* server, HttpLogSink* sink);

private:
    std::string log_path_;
    std::ofstream stream_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H
