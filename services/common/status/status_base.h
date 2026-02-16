#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <atomic>
#include <thread>
#include <httplib.h>
#include <google/protobuf/message.h>
#include "services/common/system_info.h"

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
    StatusServerBase(const std::string& title, int web_port, const google::protobuf::Message& config);
    virtual ~StatusServerBase();

    void AddModule(std::shared_ptr<StatusModule> module);
    void Start();
    void Stop();

protected:
    void SetupRoutes();
    std::string RenderPage(const std::string& current_module_id, const httplib::Request& req);
    
    std::string title_;
    int web_port_;
    const google::protobuf::Message& config_;
    
    httplib::Server http_svr_;
    std::thread http_thread_;
    std::atomic<bool> running_{false};
    
    std::vector<std::shared_ptr<StatusModule>> modules_;
};

} // namespace watzdb

#endif
