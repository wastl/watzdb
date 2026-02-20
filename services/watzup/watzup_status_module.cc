#include "services/watzup/watzup_status_module.h"
#include <ctemplate/template.h>
#include "templates/watzup_info.h"

namespace watzdb {

WatzupStatusModule::WatzupStatusModule(const std::string& cluster_id, const std::string& wm_url) 
    : cluster_id_(cluster_id), wm_url_(wm_url) {}

std::string WatzupStatusModule::GetModuleName() const { return "Registration"; }
std::string WatzupStatusModule::GetModuleId() const { return "config"; }

std::string WatzupStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("watzup", templates::watzup_info, templates::watzup_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("watzup");
    dict.SetValue("CLUSTER_ID", cluster_id_);
    dict.SetValue("STATUS", "Registered"); // Simple for now
    if (!wm_url_.empty()) dict.SetValue("WATZMANN_UI", wm_url_);
    
    std::string output;
    ctemplate::ExpandTemplate("watzup", ctemplate::DO_NOT_STRIP, &dict, &output);
    return output;
}

} // namespace watzdb
