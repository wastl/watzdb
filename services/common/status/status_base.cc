#include "services/common/status/status_base.h"
#include <ctemplate/template.h>
#include "absl/log/log.h"
#include "templates/base.h"

namespace watzdb {

StatusServerBase::StatusServerBase(const std::string& title, int web_port, const google::protobuf::Message& config)
    : title_(title), web_port_(web_port), config_(config) {
    bool ok = ctemplate::StringToTemplateCache("base", templates::base, ctemplate::DO_NOT_STRIP);
    if (!ok) LOG(ERROR) << "Failed to add base template to cache";
}

StatusServerBase::~StatusServerBase() {
    Stop();
}

void StatusServerBase::AddModule(std::shared_ptr<StatusModule> module) {
    modules_.push_back(module);
}

void StatusServerBase::Start() {
    running_ = true;
    SetupRoutes();
    http_thread_ = std::thread([this]() {
        LOG(INFO) << title_ << " (HTTP) listening on port " << web_port_;
        if (!http_svr_.listen("0.0.0.0", web_port_)) {
            LOG(ERROR) << "Failed to start HTTP server on port " << web_port_;
        }
    });
}

void StatusServerBase::Stop() {
    if (!running_) return;
    running_ = false;
    http_svr_.stop();
    if (http_thread_.joinable()) {
        http_thread_.join();
    }
}

void StatusServerBase::SetupRoutes() {
    http_svr_.Get("/", [this](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });

    for (const auto& mod : modules_) {
        std::string path = "/" + mod->GetModuleId();
        http_svr_.Get(path.c_str(), [this, mod](const httplib::Request& req, httplib::Response& res) {
            SystemInfo::Get().GetProcessInfo(); // Trigger update
            
            mod->HandleRequest(req);

            bool json_requested = false;
            if (req.has_header("Accept")) {
                if (req.get_header_value("Accept").find("application/json") != std::string::npos) {
                    json_requested = true;
                }
            }

            if (json_requested) {
                mod->UpdateData();
                res.set_content(mod->GetJson(), "application/json");
            } else {
                mod->UpdateData();
                res.set_content(RenderPage(mod->GetModuleId(), req), "text/html");
            }
        });
    }
}

std::string StatusServerBase::RenderPage(const std::string& current_module_id, const httplib::Request& req) {
    ctemplate::TemplateDictionary dict("base_dict");
    dict.SetValue("TITLE", title_);
    
    std::string content = "Module not found";
    for (const auto& mod : modules_) {
        ctemplate::TemplateDictionary* tab_dict = dict.AddSectionDictionary("TABS");
        tab_dict->SetValue("ID", mod->GetModuleId());
        tab_dict->SetValue("NAME", mod->GetModuleName());
        if (mod->GetModuleId() == current_module_id) {
            tab_dict->SetValue("CLASS", "is-active has-text-weight-bold");
            content = mod->GetHtml();
        }
    }
    
    dict.SetValue("CONTENT", content);
    
    std::string output;
    bool expanded = ctemplate::ExpandTemplate("base", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!expanded) LOG(ERROR) << "Failed to expand base template";
    return output;
}

} // namespace watzdb
