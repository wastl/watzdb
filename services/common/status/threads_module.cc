#include "services/common/status/threads_module.h"
#include <ctemplate/template.h>
#include "services/common/system_info.h"
#include "templates/thread_info.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"

namespace watzdb {

std::string ThreadsStatusModule::GetModuleName() const { return "Threads"; }
std::string ThreadsStatusModule::GetModuleId() const { return "threads"; }

std::string ThreadsStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("threads", templates::thread_info, templates::thread_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("threads_dict");
    auto& sys = SystemInfo::Get();
    
    for (const auto& thread : sys.GetThreadInfo()) {
        auto* t_dict = dict.AddSectionDictionary("THREADS");
        t_dict->SetValue("TID", std::to_string(thread.tid));
        t_dict->SetValue("NAME", thread.name);
        t_dict->SetValue("STATE", thread.state);
        t_dict->SetValue("STACK", absl::StrFormat("%.2f MB", (double)thread.stack_usage / 1024 / 1024));
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("threads", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand threads template";
    
    return output;
}

} // namespace watzdb
