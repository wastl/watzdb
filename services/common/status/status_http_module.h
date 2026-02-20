#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_HTTP_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_HTTP_MODULE_H

#include <memory>
#include <vector>
#include <string>
#include "services/common/http/http_module.h"

namespace httplib { class Server; class Request; class Response; }

namespace watzdb {

class StatusModule;

/**
 * @brief HTTP module that manages the tabbed status UI.
 * 
 * It aggregates multiple StatusModules and provides the routing logic
 * for /status, per-module HTML and JSON endpoints.
 */
class StatusHttpModule : public HttpModule {
public:
    /**
     * @brief Constructor for StatusHttpModule.
     * @param title The title of the status page.
     */
    explicit StatusHttpModule(const std::string& title);
    ~StatusHttpModule() override = default;

    /** @brief Add a status module to be managed by this HTTP module. */
    void AddModule(std::shared_ptr<StatusModule> module);

    /** @brief Register the status routes with the given httplib::Server. */
    void RegisterRoutes(httplib::Server* server) override;

private:
    std::string title_;
    std::vector<std::shared_ptr<StatusModule>> modules_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_STATUS_HTTP_MODULE_H
