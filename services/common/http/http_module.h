#ifndef WATZDB_SERVICES_COMMON_HTTP_HTTP_MODULE_H
#define WATZDB_SERVICES_COMMON_HTTP_HTTP_MODULE_H

#include <string>
#include <functional>

namespace httplib {
    class Request;
    class Response;
    class Server;
}

namespace watzdb {

/**
 * @brief Base class for HTTP modules that can register routes on an HTTP server.
 */
class HttpModule {
public:
    virtual ~HttpModule() = default;

    /**
     * @brief Register the module's routes with the given httplib::Server.
     * @param server The httplib server instance.
     */
    virtual void RegisterRoutes(httplib::Server* server) = 0;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_HTTP_HTTP_MODULE_H
