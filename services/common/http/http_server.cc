#include "services/common/http/http_server.h"
#include <httplib.h>
#include <filesystem>
#include "services/common/system_info.h"
#include "absl/log/log.h"
#include "services/common/http/http_module.h"

namespace watzdb {

HttpServer::HttpServer(const std::string& title, const WebConfig& config)
    : title_(title), config_(config) {
    http_svr_ = std::make_unique<httplib::Server>();
}

HttpServer::~HttpServer() {
    Stop();
}

void HttpServer::RegisterModule(std::shared_ptr<HttpModule> module) {
    all_modules_.push_back(module);
}


void HttpServer::Start() {
    running_ = true;
    SetupRoutes();
    http_thread_ = std::thread([this]() {
        SystemInfo::SetThreadName("http");
        LOG(INFO) << title_ << " (HTTP) listening on port " << config_.port();

        // Apply WebConfig settings
        if (config_.num_threads() > 0) {
            int32_t num_threads = config_.num_threads();
            http_svr_->new_task_queue = [num_threads] { return new httplib::ThreadPool(num_threads); };
        }

        if (config_.keep_alive_timeout_sec() > 0) {
            http_svr_->set_keep_alive_timeout(config_.keep_alive_timeout_sec());
        }

        if (config_.read_timeout_sec() > 0) {
            http_svr_->set_read_timeout(config_.read_timeout_sec(), 0);
        }

        if (config_.write_timeout_sec() > 0) {
            http_svr_->set_write_timeout(config_.write_timeout_sec(), 0);
        }

        if (!http_svr_->listen("0.0.0.0", config_.port())) {
            LOG(ERROR) << "Failed to start HTTP server on port " << config_.port();
        }
    });
}

void HttpServer::Stop() {
    if (!running_) return;
    running_ = false;
    if (http_svr_) http_svr_->stop();
    if (http_thread_.joinable()) {
        http_thread_.join();
    }
}

void HttpServer::SetLogDirectory(const std::string& log_dir) {
    if (log_dir.empty()) return;
    
    std::string access_log = (std::filesystem::path(log_dir) / "access.log").string();
    log_sink_ = std::make_unique<HttpLogSink>(access_log);
    if (http_svr_) {
        HttpLogSink::Register(http_svr_.get(), log_sink_.get());
    }
}

void HttpServer::SetupRoutes() {
    if (!http_svr_) return;

    for (const auto& mod : all_modules_) {
        mod->RegisterRoutes(http_svr_.get());
    }
}

} // namespace watzdb
