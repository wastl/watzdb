#ifndef WATZDB_SERVICES_COMMON_MONITORING_PROMETHEUS_HTTP_MODULE_H
#define WATZDB_SERVICES_COMMON_MONITORING_PROMETHEUS_HTTP_MODULE_H

#include "services/common/http/http_module.h"
#include <prometheus/registry.h>
#include <memory>

namespace watzdb {

/**
 * @brief HTTP module for exposing Prometheus metrics.
 * 
 * This module registers a route on the HTTP server that allows 
 * Prometheus to scrape metrics from the service.
 */
class PrometheusHttpModule : public HttpModule {
public:
    /**
     * @brief Constructor for PrometheusHttpModule.
     * @param registry Shared pointer to the prometheus::Registry.
     */
    explicit PrometheusHttpModule(std::shared_ptr<prometheus::Registry> registry);
    
    /**
     * @brief Register the /metrics route with the given httplib::Server.
     * @param server The httplib server.
     */
    void RegisterRoutes(httplib::Server* server) override;

private:
    std::shared_ptr<prometheus::Registry> registry_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_MONITORING_PROMETHEUS_HTTP_MODULE_H
