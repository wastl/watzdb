/**
 * @file sql_query_status_module.h
 * @brief Status page module for SQL debug queries in watzup.
 *
 * Provides an interactive SQL query form on the watzup status page,
 * displays results in tabular format, and shows SQL engine statistics
 * (query counts, latency, rows returned/inserted, error count).
 */
#ifndef WATZDB_SQL_QUERY_STATUS_MODULE_H
#define WATZDB_SQL_QUERY_STATUS_MODULE_H

#include "services/common/status/status_base.h"
#include "watzup.pb.h"

namespace watzdb {

class WatzupProxyImpl;

/**
 * @brief Status module that exposes an SQL debug interface on the watzup status page.
 *
 * Handles GET requests to /sql_query with a `sql` parameter, executes the
 * query via WatzupProxyImpl::SqlQuerySync, and renders the result as an HTML
 * table together with cumulative SQL engine statistics.
 */
class SqlQueryStatusModule : public StatusModule {
public:
    /** @brief Construct with a non-owning pointer to the proxy service. */
    explicit SqlQueryStatusModule(WatzupProxyImpl* service);

    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
    void HandleRequest(const httplib::Request& req) override;

private:
    WatzupProxyImpl* service_;

    struct QueryResult {
        std::string sql;
        std::string status;
        std::vector<std::string> columns;
        struct Row {
            std::vector<std::string> cells;
        };
        std::vector<Row> rows;
        double latency_ms = 0.0;
        double query_latency_ms = 0.0;
        std::vector<std::string> contributing_tasks;
        bool has_result = false;
    };
    QueryResult last_result_;

    /** @brief Render a Value to a human-readable string for display. */
    static std::string RenderValue(const Value& val);
};

} // namespace watzdb

#endif // WATZDB_SQL_QUERY_STATUS_MODULE_H
