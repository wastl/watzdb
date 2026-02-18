#include "services/common/status/rpc_module.h"
#include "services/common/status/rpc_trace.h"
#include <ctemplate/template.h>
#include "templates/rpc_info.h"
#include "absl/log/log.h"

namespace watzdb {

std::string RpcStatusModule::GetModuleName() const { return "RPCs"; }
std::string RpcStatusModule::GetModuleId() const { return "rpc"; }

std::string RpcStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("rpc", templates::rpc_info, templates::rpc_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("rpc_dict");
    auto& trace = RpcTrace::Get();
    auto stats = trace.GetRpcStats();
    auto incoming = trace.GetIncomingRequests();
    auto outgoing = trace.GetOutgoingRequests();
    
    for (const auto& s : stats) {
        ctemplate::TemplateDictionary* s_dict = dict.AddSectionDictionary("STATS");
        s_dict->SetValue("SERVICE", s.service);
        s_dict->SetValue("METHOD", s.method);
        s_dict->SetValue("CALLS", std::to_string(s.call_count));
        s_dict->SetValue("ERRORS", std::to_string(s.error_count));
        s_dict->SetFormattedValue("LATENCY", "%.2f", s.avg_latency_ms);
    }
    
    for (const auto& r : incoming) {
        ctemplate::TemplateDictionary* i_dict = dict.AddSectionDictionary("INCOMING");
        i_dict->SetValue("SERVICE", r.service);
        i_dict->SetValue("METHOD", r.method);
        i_dict->SetValue("STATUS", r.status);
        i_dict->SetFormattedValue("LATENCY", "%.2f", r.latency_ms);
        i_dict->SetValue("TIME", r.start_time);
        i_dict->SetValue("REQUEST", r.request_text);
        i_dict->SetValue("RESPONSE", r.response_text);
    }

    for (const auto& r : outgoing) {
        ctemplate::TemplateDictionary* o_dict = dict.AddSectionDictionary("OUTGOING");
        o_dict->SetValue("SERVICE", r.service);
        o_dict->SetValue("METHOD", r.method);
        o_dict->SetValue("STATUS", r.status);
        o_dict->SetFormattedValue("LATENCY", "%.2f", r.latency_ms);
        o_dict->SetValue("TIME", r.start_time);
        o_dict->SetValue("REQUEST", r.request_text);
        o_dict->SetValue("RESPONSE", r.response_text);
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("rpc", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand rpc template";
    return output;
}

} // namespace watzdb
