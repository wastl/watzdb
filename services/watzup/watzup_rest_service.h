#ifndef WATZDB_SERVICES_WATZUP_REST_SERVICE_H
#define WATZDB_SERVICES_WATZUP_REST_SERVICE_H

#include <memory>
#include <string>
#include "services/watzup/watzup_service.h"

namespace httplib {
    class Server;
    class Request;
    class Response;
}

#include "services/common/http/http_module.h"

namespace watzdb {

class WatzupRestService : public HttpModule {
public:
    WatzupRestService(WatzupProxyImpl* service);
    virtual ~WatzupRestService() = default;

    /**
     * @brief Register the REST endpoints with the given httplib server.
     * @param server The httplib server.
     */
    void RegisterRoutes(httplib::Server* server) override;

private:
    void HandlePut(const httplib::Request& req, httplib::Response& res);
    void HandleGet(const httplib::Request& req, httplib::Response& res);
    void HandleDelete(const httplib::Request& req, httplib::Response& res);
    void HandleScan(const httplib::Request& req, httplib::Response& res);
    void HandleImport(const httplib::Request& req, httplib::Response& res);
    /** @brief Handle POST /api/v1/sql — execute an SQL query and return JSON results. */
    void HandleSqlQuery(const httplib::Request& req, httplib::Response& res);

    WatzupProxyImpl* service_;
};

} // namespace watzdb

#endif
