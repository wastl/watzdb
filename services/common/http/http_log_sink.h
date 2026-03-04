#ifndef WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H
#define WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H

#include "services/common/log/file_log_sink.h"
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
 * @brief An absl::LogSink that writes to a specific file for HTTP access.
 */
class HttpLogSink : public FileLogSink {
public:
    explicit HttpLogSink(const std::string& log_path);
    ~HttpLogSink() override = default;

    /**
     * @brief Helper to register a logger function with httplib::Server
     * that routes logs to this sink.
     */
    static void Register(httplib::Server* server, HttpLogSink* sink);

private:
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_HTTP_HTTP_LOG_SINK_H
