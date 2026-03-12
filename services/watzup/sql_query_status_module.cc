/**
 * @file sql_query_status_module.cc
 * @brief Implementation of the SQL debug status module for watzup.
 */
#include "services/watzup/sql_query_status_module.h"
#include <httplib.h>
#include "services/watzup/watzup_service.h"
#include <ctemplate/template.h>
#include "templates/sql_query.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include <cstring>

namespace watzdb {

SqlQueryStatusModule::SqlQueryStatusModule(WatzupProxyImpl* service) : service_(service) {}

std::string SqlQueryStatusModule::GetModuleName() const { return "SQL Query"; }
std::string SqlQueryStatusModule::GetModuleId() const { return "sql_query"; }

std::string SqlQueryStatusModule::RenderValue(const Value& val) {
    if (val.content_type() == Value::INT32 && val.content().size() == 4) {
        int32_t iv; memcpy(&iv, val.content().data(), 4);
        return std::to_string(iv);
    }
    if (val.content_type() == Value::INT64 && val.content().size() == 8) {
        int64_t iv; memcpy(&iv, val.content().data(), 8);
        return std::to_string(iv);
    }
    return val.content();
}

void SqlQueryStatusModule::HandleRequest(const httplib::Request& req) {
    if (!req.has_param("sql")) return;
    std::string sql = req.get_param_value("sql");
    if (sql.empty()) return;

    last_result_ = QueryResult{};
    last_result_.sql = sql;
    last_result_.has_result = true;

    auto start = std::chrono::steady_clock::now();
    SqlQueryResponse resp = service_->SqlQuerySync(sql);
    auto end = std::chrono::steady_clock::now();
    last_result_.latency_ms = std::chrono::duration<double, std::milli>(end - start).count();

    if (resp.status().code() == Status::OK) {
        last_result_.status = "OK";
    } else {
        last_result_.status = absl::StrFormat("ERROR: %s", resp.status().message());
    }

    for (const auto& col : resp.columns()) {
        last_result_.columns.push_back(col);
    }
    for (const auto& row : resp.rows()) {
        QueryResult::Row r;
        for (const auto& val : row.values()) {
            r.cells.push_back(RenderValue(val));
        }
        last_result_.rows.push_back(std::move(r));
    }
    last_result_.query_latency_ms = resp.query_latency_ms();
    for (const auto& t : resp.contributing_tasks())
        last_result_.contributing_tasks.push_back(t);
}

std::string SqlQueryStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("sql_query", templates::sql_query,
                                     templates::sql_query_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("sql_query_dict");

    dict.SetValue("SQL", last_result_.sql);

    if (last_result_.has_result) {
        dict.ShowSection("HAS_RESULT");
        dict.SetValue("STATUS", last_result_.status);

        if (!last_result_.columns.empty()) {
            dict.ShowSection("SHOW_TABLE");
            for (const auto& col : last_result_.columns) {
                auto* cd = dict.AddSectionDictionary("COLUMNS");
                cd->SetValue("COL_NAME", col);
            }
            for (const auto& row : last_result_.rows) {
                auto* rd = dict.AddSectionDictionary("ROWS");
                for (const auto& cell : row.cells) {
                    auto* cd = rd->AddSectionDictionary("CELLS");
                    cd->SetValue("CELL_VALUE", cell);
                }
            }
            dict.SetIntValue("ROW_COUNT", last_result_.rows.size());
            dict.SetFormattedValue("QUERY_LATENCY_MS", "%.3f", last_result_.query_latency_ms);
            if (!last_result_.contributing_tasks.empty()) {
                dict.ShowSection("HAS_CONTRIBUTING_TASKS");
                for (const auto& t : last_result_.contributing_tasks) {
                    auto* td = dict.AddSectionDictionary("CONTRIBUTING_TASKS");
                    td->SetValue("TASK_ADDR", t);
                }
            }
        }

        dict.SetFormattedValue("LATENCY_MS", "%.3f", last_result_.latency_ms);

        // Populate cumulative stats from the engine
        const auto& stats = service_->GetSqlStats();
        dict.SetIntValue("TOTAL_QUERIES", stats.total_queries.load());
        dict.SetIntValue("SELECT_COUNT", stats.select_count.load());
        dict.SetIntValue("INSERT_COUNT", stats.insert_count.load());
        dict.SetIntValue("CREATE_COUNT", stats.create_table_count.load());
        dict.SetIntValue("TOTAL_ROWS_RETURNED", stats.total_rows_returned.load());
        dict.SetIntValue("TOTAL_ROWS_INSERTED", stats.total_rows_inserted.load());
        dict.SetIntValue("ERROR_COUNT", stats.error_count.load());
    }

    std::string output;
    bool ok = ctemplate::ExpandTemplate("sql_query", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand sql_query template";
    return output;
}

} // namespace watzdb
