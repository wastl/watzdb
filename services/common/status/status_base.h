#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <atomic>
#include <thread>
#include <google/protobuf/message.h>
#include <prometheus/registry.h>
#include "config.pb.h"

namespace httplib {
    class Request;
    class Response;
    class Server;
}

namespace watzdb {

class StatusModule {
public:
    virtual ~StatusModule() = default;
    virtual std::string GetModuleName() const = 0;
    virtual std::string GetModuleId() const = 0; // used for tabs/routing
    virtual std::string GetHtml() = 0;
    virtual std::string GetJson() { return "{}"; }
    virtual void UpdateData() {}
    virtual void HandleRequest(const httplib::Request& req) {}
};

class StatusServerBase {
public:
    StatusServerBase(const std::string& title, const WebConfig& config);
    virtual ~StatusServerBase();

    void AddModule(std::shared_ptr<StatusModule> module);
    void SetRegistry(std::shared_ptr<prometheus::Registry> registry);
    void Start();
    void Stop();

protected:
    void SetupRoutes();
    std::string RenderPage(const std::string& current_module_id, const httplib::Request& req);
    
    std::string title_;
    WebConfig config_;
    
    std::unique_ptr<httplib::Server> http_svr_;
    std::thread http_thread_;
    std::atomic<bool> running_{false};
    
    std::vector<std::shared_ptr<StatusModule>> modules_;
    std::shared_ptr<prometheus::Registry> registry_;
};

} // namespace watzdb

#endif
