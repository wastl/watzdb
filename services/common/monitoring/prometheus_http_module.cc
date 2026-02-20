#include "services/common/monitoring/prometheus_http_module.h"
#include <httplib.h>
#include <prometheus/text_serializer.h>
#include <sstream>

namespace watzdb {

PrometheusHttpModule::PrometheusHttpModule(std::shared_ptr<prometheus::Registry> registry)
    : registry_(registry) {}

void PrometheusHttpModule::RegisterRoutes(httplib::Server* server) {
    server->Get("/metrics", [this](const httplib::Request&, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        if (registry_) {
            prometheus::TextSerializer serializer;
            std::stringstream ss;
            serializer.Serialize(ss, registry_->Collect());
            res.set_content(ss.str(), "text/plain");
        } else {
            res.set_content("# No metrics available\n", "text/plain");
        }
    });
}

} // namespace watzdb
