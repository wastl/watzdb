#include "services/common/http/http_log_sink.h"
#include <httplib.h>
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include <filesystem>

namespace watzdb {

HttpLogSink::HttpLogSink(const std::string& log_path) : FileLogSink(log_path) {}

void HttpLogSink::Register(httplib::Server* server, HttpLogSink* sink) {
    if (!server || !sink) return;

    server->set_logger([sink](const httplib::Request& req, const httplib::Response& res) {
        LOG(INFO).ToSinkOnly(sink) << absl::StrFormat(
            "%s %s %d %s", req.method, req.path, res.status, req.remote_addr);
    });
}

} // namespace watzdb
