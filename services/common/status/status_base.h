#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_BASE_H

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <atomic>
#include <thread>
#include <google/protobuf/message.h>
#include "services/common/http/http_module.h"

namespace httplib {
    class Request;
}

namespace watzdb {

/**
 * @brief Base class for status display modules.
 * 
 * Each status module corresponds to a tab or section in the web status UI.
 */
class StatusModule : public HttpModule {
public:
    virtual ~StatusModule() = default;
    /** @brief Get the user-friendly name of the module (e.g., for tabs). */
    virtual std::string GetModuleName() const = 0;
    /** @brief Get the unique ID of the module (used for routing/URL). */
    virtual std::string GetModuleId() const = 0;
    /** @brief Get the HTML content to display for this module. */
    virtual std::string GetHtml() = 0;
    /** @brief Get the JSON content for this module (e.g., for API or AJAX). */
    virtual std::string GetJson() { return "{}"; }
    /** @brief Update the internal data of the module before display. */
    virtual void UpdateData() {}
    /** @brief Handle custom HTTP requests for this module. */
    virtual void HandleRequest(const httplib::Request& req) {}

    /**
     * @brief From HttpModule. Registration handled specially to support the tabbed UI.
     * @param server The httplib server.
     */
    void RegisterRoutes(httplib::Server* server) override {}
};

} // namespace watzdb

#endif
