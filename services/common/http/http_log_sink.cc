#include "services/common/http/http_log_sink.h"
#include <httplib.h>
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include <filesystem>

namespace watzdb {

HttpLogSink::HttpLogSink(const std::string& log_path) : log_path_(log_path) {
    std::filesystem::path p(log_path);
    if (p.has_parent_path()) {
        std::filesystem::create_directories(p.parent_path());
    }
    stream_.open(log_path, std::ios::app);
}

HttpLogSink::~HttpLogSink() {
    if (stream_.is_open()) {
        stream_.close();
    }
}

void HttpLogSink::Send(const absl::LogEntry& entry) {
    if (stream_.is_open()) {
        stream_ << entry.text_message_with_prefix() << std::endl;
    }
}

void HttpLogSink::Register(httplib::Server* server, HttpLogSink* sink) {
    if (!server || !sink) return;

    server->set_logger([sink](const httplib::Request& req, const httplib::Response& res) {
        LOG(INFO).ToSinkOnly(sink) << absl::StrFormat(
            "%s %s %d %s", req.method, req.path, res.status, req.remote_addr);
    });
}

} // namespace watzdb
