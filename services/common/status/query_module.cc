#include "services/common/status/query_module.h"
#include <httplib.h>
#include "services/watzup/watzup_service.h"
#include <ctemplate/template.h>
#include "templates/query.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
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
        
        grpc::ServerContext context;
        if (last_result_.op == "GET") {
            WatzupGetRequest g_req;
            g_req.set_key(last_result_.key);
            WatzupGetResponse g_res;
            auto status = service_->Get(&context, &g_req, &g_res);
            last_result_.status = status.ok() ? "OK" : absl::StrFormat("gRPC Error: %s", status.error_message());
            if (status.ok()) {
                last_result_.status = absl::StrFormat("Status: %d", g_res.status().code());
                last_result_.value_result = g_res.value();
            }
        } else if (last_result_.op == "PUT") {
            WatzupPutRequest p_req;
            p_req.set_key(last_result_.key);
            p_req.set_value(last_result_.value);
            WatzupPutResponse p_res;
            auto status = service_->Put(&context, &p_req, &p_res);
            last_result_.status = status.ok() ? absl::StrFormat("Status: %d", p_res.status().code()) : absl::StrFormat("gRPC Error: %s", status.error_message());
            last_result_.value_result = "";
        } else if (last_result_.op == "DELETE") {
            WatzupDeleteRequest d_req;
            d_req.set_key(last_result_.key);
            WatzupDeleteResponse d_res;
            auto status = service_->Delete(&context, &d_req, &d_res);
            last_result_.status = status.ok() ? absl::StrFormat("Status: %d", d_res.status().code()) : absl::StrFormat("gRPC Error: %s", status.error_message());
            last_result_.value_result = "";
        }
    }
}

std::string QueryStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("query", templates::query, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("query_dict");
    
    dict.SetValue("KEY", last_result_.key);
    dict.SetValue("VALUE", last_result_.value);
    if (last_result_.op == "GET") dict.SetValue("OP_GET_SELECTED", "selected");
    else if (last_result_.op == "PUT") dict.SetValue("OP_PUT_SELECTED", "selected");
    else if (last_result_.op == "DELETE") dict.SetValue("OP_DELETE_SELECTED", "selected");

    auto debug = service_->GetLastOpDebug();
    if (last_result_.has_result) {
        dict.ShowSection("HAS_RESULT");
        dict.SetValue("STATUS", last_result_.status);
        if (!last_result_.value_result.empty()) {
            dict.SetValue("VALUE_RESULT", last_result_.value_result);
        }
        dict.SetValue("CLUSTER_ID", std::to_string(debug.cluster_id));
        dict.SetValue("WATZLET_ADDR", debug.watzlet_address);
        dict.SetValue("FORWARDED", debug.forwarded ? "Yes" : "No");
        dict.SetFormattedValue("LATENCY", "%.2f", debug.latency_ms);
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("query", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand query template";
    return output;
}

} // namespace watzdb
