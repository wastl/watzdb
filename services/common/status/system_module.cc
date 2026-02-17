#include "services/common/status/system_module.h"
#include <ctemplate/template.h>
#include <google/protobuf/text_format.h>
#include "services/common/system_info.h"
#include "templates/system_info.h"
#include "absl/log/log.h"

namespace watzdb {

SystemStatusModule::SystemStatusModule(const google::protobuf::Message& config) : config_(config) {}

std::string SystemStatusModule::GetModuleName() const { return "Status"; }
std::string SystemStatusModule::GetModuleId() const { return "status"; }

std::string SystemStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("sys", templates::system_info, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("sys_dict");
    auto& sys = SystemInfo::Get();
    auto proc = sys.GetProcessInfo();
    
    dict.SetValue("PID", std::to_string(proc.pid));
    dict.SetValue("UPTIME", proc.uptime);
    dict.SetFormattedValue("CPU", "%.2f", proc.cpu_usage);
    dict.SetValue("RSS", std::to_string(proc.mem_rss / 1024 / 1024));
    dict.SetValue("THREADS", std::to_string(sys.GetNumThreads()));

    if (!sys.GetLogFile().empty()) dict.SetValue("LOG_FILE", sys.GetLogFile());
    if (!sys.GetDbPath().empty()) dict.SetValue("DB_PATH", sys.GetDbPath());
    if (!sys.GetRaftLogPath().empty()) dict.SetValue("RAFT_LOG_PATH", sys.GetRaftLogPath());
    
    if (sys.GetPrometheusPort() > 0) {
        dict.SetValue("PROM_URL", absl::StrFormat("http://localhost:%d/metrics", sys.GetPrometheusPort()));
    }

    for (const auto& port : sys.GetListeningPorts()) {
        auto* p_dict = dict.AddSectionDictionary("PORTS");
        p_dict->SetValue("LABEL", port.label);
        p_dict->SetValue("ADDRESS", port.address);
        p_dict->SetValue("PORT", std::to_string(port.port));
    }

    for (const auto& conn : sys.GetTcpConnections()) {
        auto* c_dict = dict.AddSectionDictionary("CONNS");
        c_dict->SetValue("LOCAL", absl::StrFormat("%s:%d", conn.local_address, conn.local_port));
        c_dict->SetValue("REMOTE", absl::StrFormat("%s:%d", conn.remote_address, conn.remote_port));
        c_dict->SetValue("STATE", conn.state);
    }

    for (const auto& thread : sys.GetThreadInfo()) {
        auto* t_dict = dict.AddSectionDictionary("THREAD_LIST");
        t_dict->SetValue("TID", std::to_string(thread.tid));
        t_dict->SetValue("NAME", thread.name);
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("sys", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand sys template";
    
    // Append config for now as simple pre
    std::string config_str;
    google::protobuf::TextFormat::PrintToString(config_, &config_str);
    output += "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Config Proto</p></header>";
    output += "<div class=\"card-content\"><pre>" + config_str + "</pre></div></div>";
    
    return output;
}

} // namespace watzdb
