#include "services/common/status/system_module.h"
#include <ctemplate/template.h>
#include <google/protobuf/text_format.h>
#include "templates/system_info.h"
#include "absl/log/log.h"

namespace watzdb {

SystemStatusModule::SystemStatusModule(const google::protobuf::Message& config) : config_(config) {}

std::string SystemStatusModule::GetModuleName() const { return "Status"; }
std::string SystemStatusModule::GetModuleId() const { return "status"; }

std::string SystemStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("sys", templates::system_info, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("sys_dict");
    auto proc = SystemInfo::Get().GetProcessInfo();
    dict.SetValue("PID", std::to_string(proc.pid));
    dict.SetValue("UPTIME", proc.uptime);
    dict.SetFormattedValue("CPU", "%.2f", proc.cpu_usage);
    dict.SetValue("RSS", std::to_string(proc.mem_rss / 1024 / 1024));
    dict.SetValue("THREADS", std::to_string(SystemInfo::Get().GetNumThreads()));
    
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
