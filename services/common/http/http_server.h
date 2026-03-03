#ifndef WATZDB_SERVICES_COMMON_HTTP_HTTP_SERVER_H
#define WATZDB_SERVICES_COMMON_HTTP_HTTP_SERVER_H

#include <string>
#include <vector>
#include <memory>
#include <atomic>
#include <thread>
#include "services/common/http/http_module.h"
#include "services/common/http/http_log_sink.h"
#include "config.pb.h"

namespace httplib {
    class Server;
}

namespace watzdb {

/**
 * @brief Generic HTTP server for WatzDB services.
 * 
 * This class wraps httplib::Server and provides common functionality
 * while remaining agnostic of specific modules (status, metrics, REST).
 */
class HttpServer {
public:
    /**
     * @brief Constructor for HttpServer.
     * @param title The title of the server, used for logging and UI.
     * @param config Configuration settings for the web server.
     */
    HttpServer(const std::string& title, const WebConfig& config);

    /** @brief Destructor for HttpServer. Stops the server if it's running. */
    ~HttpServer();

    /**
     * @brief Register an HTTP module with the server.
     * @param module A shared pointer to the HttpModule to be registered.
     */
    void RegisterModule(std::shared_ptr<HttpModule> module);

    /** @brief Start the HTTP server in a background thread. */
    void Start();

    /** @brief Stop the HTTP server. */
    void Stop();

    /** @brief Get the underlying httplib::Server for custom route registration. */
    httplib::Server* GetRawServer() { return http_svr_.get(); }

    /** @brief Set the directory for HTTP logs (access.log). */
    void SetLogDirectory(const std::string& log_dir);

private:
    void SetupRoutes();

    std::string title_;
    WebConfig config_;
    
    std::unique_ptr<httplib::Server> http_svr_;
    std::unique_ptr<HttpLogSink> log_sink_;
    std::thread http_thread_;
    std::atomic<bool> running_{false};
    
    std::vector<std::shared_ptr<HttpModule>> all_modules_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_HTTP_HTTP_SERVER_H
