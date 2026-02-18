#include "services/common/status/log_module.h"
#include <httplib.h>
#include <ctemplate/template.h>
#include <fstream>
#include <sstream>
#include <vector>
#include <algorithm>
#include "templates/logs_info.h"
#include "services/common/system_info.h"

namespace watzdb {

std::string LogStatusModule::GetModuleName() const { return "Logs"; }
std::string LogStatusModule::GetModuleId() const { return "logs"; }

void LogStatusModule::HandleRequest(const httplib::Request& req) {
    // Parse optional page param (?page=N). Defaults to 0 (newest 100 lines)
    page_ = 0;
    if (req.has_param("page")) {
        try {
            page_ = std::max(0, std::stoi(req.get_param_value("page")));
        } catch (...) {
            page_ = 0;
        }
    }
}

static inline std::string HtmlEscape(const std::string& in) {
    std::string out;
    out.reserve(in.size());
    for (char c : in) {
        switch (c) {
            case '&': out += "&amp;"; break;
            case '<': out += "&lt;"; break;
            case '>': out += "&gt;"; break;
            default: out += c; break;
        }
    }
    return out;
}

std::string LogStatusModule::GetHtml() {
    auto log_file = SystemInfo::Get().GetLogFile();
    std::vector<std::string> lines;
    if (log_file.empty()) {
        lines.push_back("Log file not configured");
    } else {
        std::ifstream ifs(log_file);
        if (!ifs.is_open()) {
            lines.push_back(std::string("Could not open log file: ") + log_file);
        } else {
            std::string line;
            while (std::getline(ifs, line)) {
                lines.push_back(line);
            }
        }
    }

    // Determine window [start, end) for the requested page (100 lines per page)
    const int total = static_cast<int>(lines.size());
    const int page_size = kPageSize;
    int end = total - page_ * page_size;
    int start = std::max(0, end - page_size);
    if (end < 0) { end = 0; }
    if (start > end) { start = end; }

    // Build navigation (newer/older)
    std::stringstream nav;
    nav << "<nav class=\"level\">";
    nav << "<div class=\"level-left\">";
    if (page_ > 0) {
        nav << "<a class=\"button is-light mr-2\" href=\"/logs?page=" << (page_ - 1) << "\">Newer</a>";
    } else {
        nav << "<button class=\"button is-light mr-2\" disabled>Newer</button>";
    }
    if (end > 0 && start > 0) {
        nav << "<a class=\"button is-light\" href=\"/logs?page=" << (page_ + 1) << "\">Older</a>";
    } else if (total > end) {
        // when there are more older entries beyond current end
        nav << "<a class=\"button is-light\" href=\"/logs?page=" << (page_ + 1) << "\">Older</a>";
    } else {
        nav << "<button class=\"button is-light\" disabled>Older</button>";
    }
    nav << "</div>";
    nav << "<div class=\"level-right\"><span class=\"tag is-light\">Showing lines "
        << (start + 1) << " - " << end << " of " << total << "</span></div>";
    nav << "</nav>";

    // Render selected lines with simple severity highlighting based on Abseil/NuRaft prefixes (I/W/E, etc.)
    std::stringstream content;
    content << nav.str();
    content << "<pre style=\"white-space: pre-wrap; word-wrap: break-word; background-color: #0a0a0a; color: #eee; padding: 10px; border-radius: 4px; font-family: monospace;\">";
    for (int i = start; i < end; ++i) {
        const std::string& l = lines[i];
        const char sev = l.empty() ? 'I' : l[0];
        const char cls = (sev == 'E') ? 'r' : (sev == 'W') ? 'o' : (sev == 'D' || sev == 'V') ? 'g' : 'n';
        // Map to Bulma color utility classes
        const char* span_class = (cls == 'r') ? "has-text-danger" : (cls == 'o') ? "has-text-warning" : (cls == 'g') ? "has-text-grey-light" : "has-text-white";
        content << "<span class=\"" << span_class << "\">" << HtmlEscape(l) << "</span>\n";
    }
    content << "</pre>";
    content << nav.str();

    ctemplate::StringToTemplateCache("logs", templates::logs_info, templates::logs_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("logs");
    dict.SetValue("LOG_CONTENT", content.str());

    std::string output;
    ctemplate::ExpandTemplate("logs", ctemplate::DO_NOT_STRIP, &dict, &output);
    return output;
}

} // namespace watzdb
