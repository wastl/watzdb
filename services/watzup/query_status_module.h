#ifndef WATZDB_SERVICES_COMMON_STATUS_QUERY_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_QUERY_MODULE_H

#include "services/common/status/status_base.h"
#include "common.pb.h"

namespace watzdb {

class WatzupProxyImpl;

class QueryStatusModule : public StatusModule {
public:
    explicit QueryStatusModule(WatzupProxyImpl* service);
    
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
    void HandleRequest(const httplib::Request& req) override;

private:
    WatzupProxyImpl* service_;
    
    struct QueryResult {
        std::string op;
        std::string key;
        std::string value;
        std::string status;
        std::string value_result;
        struct KV {
            std::string k;
            std::string v;
        };
        std::vector<KV> scan_results;
        RequestTrace last_trace;
        double last_latency_ms = 0;
        bool has_result = false;
    };
    QueryResult last_result_;
};

} // namespace watzdb

#endif
