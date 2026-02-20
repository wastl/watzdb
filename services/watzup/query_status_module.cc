#include "services/watzup/query_status_module.h"
#include <httplib.h>
#include "services/watzup/watzup_service.h"
#include <ctemplate/template.h>
#include "templates/query.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include <google/protobuf/text_format.h>
#include "watzup.pb.h"

namespace watzdb {

QueryStatusModule::QueryStatusModule(WatzupProxyImpl* service) : service_(service) {}

std::string QueryStatusModule::GetModuleName() const { return "Query"; }
std::string QueryStatusModule::GetModuleId() const { return "query"; }

void QueryStatusModule::HandleRequest(const httplib::Request& req) {
    if (req.has_param("op") && req.has_param("key")) {
        last_result_.op = req.get_param_value("op");
        last_result_.key = req.get_param_value("key");
        last_result_.value = req.has_param("value") ? req.get_param_value("value") : "";
        last_result_.has_result = true;
        
        last_result_.scan_results.clear();
        
        grpc::CallbackServerContext context;
        auto start = std::chrono::steady_clock::now();
        if (last_result_.op == "GET") {
            GetRequest g_req;
            g_req.set_key(last_result_.key);
            GetResponse g_res;
            service_->GetSync(&g_req, &g_res);
            last_result_.status = absl::StrFormat("Status: %d (%s)", g_res.status().code(), g_res.status().message());
            if (g_res.status().code() == Status::OK) {
                google::protobuf::TextFormat::PrintToString(g_res.value(), &last_result_.value_result);
            } else {
                last_result_.value_result = "";
            }
            last_result_.last_trace = g_res.trace();
        } else if (last_result_.op == "PUT") {
            PutRequest p_req;
            p_req.set_key(last_result_.key);
            p_req.mutable_value()->set_content(last_result_.value);
            p_req.mutable_value()->set_content_type(Value::TEXT);
            p_req.mutable_value()->set_charset(Value::UTF8);
            PutResponse p_res;
            service_->PutSync(&p_req, &p_res);
            last_result_.status = absl::StrFormat("Status: %d (%s)", p_res.status().code(), p_res.status().message());
            last_result_.value_result = "";
            last_result_.last_trace = p_res.trace();
        } else if (last_result_.op == "DELETE") {
            DeleteRequest d_req;
            d_req.set_key(last_result_.key);
            DeleteResponse d_res;
            service_->DeleteSync(&d_req, &d_res);
            last_result_.status = absl::StrFormat("Status: %d (%s)", d_res.status().code(), d_res.status().message());
            last_result_.value_result = "";
            last_result_.last_trace = d_res.trace();
        } else if (last_result_.op == "SCAN") {
            std::vector<std::pair<std::string, std::string>> out;
            std::string status_text;
            bool ok = service_->DebugScanCollect(last_result_.key, last_result_.value, 100, out, &status_text);
            last_result_.status = ok ? status_text : absl::StrFormat("gRPC Error: %s", status_text);
            for (const auto& kv : out) {
                last_result_.scan_results.push_back({kv.first, kv.second});
            }
            last_result_.value_result = "";
            last_result_.last_trace.Clear();
        }
        auto end = std::chrono::steady_clock::now();
        last_result_.last_latency_ms = std::chrono::duration<double, std::milli>(end - start).count();
    }
}

std::string QueryStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("query", templates::query, templates::query_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("query_dict");
    
    dict.SetValue("KEY", last_result_.key);
    dict.SetValue("VALUE", last_result_.value);
    if (last_result_.op == "GET") dict.SetValue("OP_GET_SELECTED", "selected");
    else if (last_result_.op == "PUT") dict.SetValue("OP_PUT_SELECTED", "selected");
    else if (last_result_.op == "DELETE") dict.SetValue("OP_DELETE_SELECTED", "selected");
    else if (last_result_.op == "SCAN") dict.SetValue("OP_SCAN_SELECTED", "selected");

    if (last_result_.has_result) {
        dict.ShowSection("HAS_RESULT");
        dict.SetValue("STATUS", last_result_.status);
        if (last_result_.op == "GET" && !last_result_.value_result.empty()) {
            dict.ShowSection("SHOW_VALUE");
            dict.SetValue("VALUE_RESULT", last_result_.value_result);
        }
        
        if (!last_result_.scan_results.empty()) {
            dict.ShowSection("SHOW_SCAN_RESULTS");
            for (const auto& kv : last_result_.scan_results) {
                auto* kv_dict = dict.AddSectionDictionary("SCAN_RESULTS");
                kv_dict->SetValue("K", kv.k);
                kv_dict->SetValue("V", kv.v);
            }
        }
        if (last_result_.op != "SCAN") {
            dict.SetValue("CLUSTER_ID", std::to_string(last_result_.last_trace.cluster_id()));
            dict.SetValue("WATZLET_ADDR", last_result_.last_trace.watzlet_address());
            dict.SetValue("FORWARDED", last_result_.last_trace.forwarded() ? "Yes" : "No");
            dict.SetFormattedValue("LATENCY", "%.2f", last_result_.last_latency_ms);
        }
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("query", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand query template";
    return output;
}

} // namespace watzdb
