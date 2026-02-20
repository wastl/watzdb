#include "services/common/status/status_http_module.h"
#include <ctemplate/template.h>
#include <httplib.h>
#include "services/common/status/status_base.h"
#include "services/common/system_info.h"
#include "absl/log/log.h"
#include "templates/base.h"

namespace watzdb {

StatusHttpModule::StatusHttpModule(const std::string& title) : title_(title) {}

void StatusHttpModule::AddModule(std::shared_ptr<StatusModule> module) {
    modules_.push_back(module);
}

void StatusHttpModule::RegisterRoutes(httplib::Server* server) {
    if (!server) return;

    // Default index redirects to /status
    server->Get("/", [](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });

    // Preload base template (best-effort)
    try {
        ctemplate::StringToTemplateCache("base", templates::base, templates::base_size, ctemplate::DO_NOT_STRIP);
    } catch (...) {}

    for (const auto& mod : modules_) {
        std::string path = "/" + mod->GetModuleId();
        server->Get(path, [this, mod](const httplib::Request& req, httplib::Response& res) {
            SystemInfo::Get().GetProcessInfo();
            mod->HandleRequest(req);

            bool json_requested = false;
            if (req.has_header("Accept")) {
                if (req.get_header_value("Accept").find("application/json") != std::string::npos) {
                    json_requested = true;
                }
            }

            mod->UpdateData();
            if (json_requested) {
                res.set_content(mod->GetJson(), "application/json");
            } else {
                ctemplate::TemplateDictionary dict("base_dict");
                dict.SetValue("TITLE", title_);
                std::string content = "Module not found";
                for (const auto& m : modules_) {
                    ctemplate::TemplateDictionary* tab_dict = dict.AddSectionDictionary("TABS");
                    tab_dict->SetValue("ID", m->GetModuleId());
                    tab_dict->SetValue("NAME", m->GetModuleName());
                    if (m->GetModuleId() == mod->GetModuleId()) {
                        tab_dict->SetValue("CLASS", "is-active has-text-weight-bold");
                        content = mod->GetHtml();
                    }
                }
                dict.SetValue("CONTENT", content);
                std::string output;
                bool expanded = ctemplate::ExpandTemplate("base", ctemplate::DO_NOT_STRIP, &dict, &output);
                if (!expanded) LOG(ERROR) << "Failed to expand base template";
                res.set_content(output, "text/html");
            }
        });
    }

    // /status shows first module by default
    if (!modules_.empty()) {
        server->Get("/status", [this](const httplib::Request& req, httplib::Response& res) {
            ctemplate::TemplateDictionary dict("base_dict");
            dict.SetValue("TITLE", title_);
            std::string content = modules_[0]->GetHtml();
            for (const auto& m : modules_) {
                ctemplate::TemplateDictionary* tab_dict = dict.AddSectionDictionary("TABS");
                tab_dict->SetValue("ID", m->GetModuleId());
                tab_dict->SetValue("NAME", m->GetModuleName());
                if (m == modules_[0]) {
                    tab_dict->SetValue("CLASS", "is-active has-text-weight-bold");
                }
            }
            dict.SetValue("CONTENT", content);
            std::string output;
            bool expanded = ctemplate::ExpandTemplate("base", ctemplate::DO_NOT_STRIP, &dict, &output);
            if (!expanded) LOG(ERROR) << "Failed to expand base template";
            res.set_content(output, "text/html");
        });
    }
}

} // namespace watzdb
