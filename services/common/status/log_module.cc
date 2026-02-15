#include "services/common/status/log_module.h"
#include <ctemplate/template.h>
#include <fstream>
#include "templates/logs_info.h"
#include "services/common/system_info.h"

namespace watzdb {

std::string LogStatusModule::GetModuleName() const { return "Logs"; }
std::string LogStatusModule::GetModuleId() const { return "logs"; }

std::string LogStatusModule::GetHtml() {
    auto log_file = SystemInfo::Get().GetLogFile();
    std::string content;
    if (log_file.empty()) {
        content = "Log file not configured";
    } else {
        std::ifstream ifs(log_file);
        if (!ifs.is_open()) {
            content = "Could not open log file: " + log_file;
        } else {
            content.assign((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        }
    }
    
    ctemplate::StringToTemplateCache("logs", templates::logs_info, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("logs");
    dict.SetValue("LOG_CONTENT", content);
    
    std::string output;
    ctemplate::ExpandTemplate("logs", ctemplate::DO_NOT_STRIP, &dict, &output);
    return output;
}

} // namespace watzdb
