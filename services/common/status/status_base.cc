#include "services/common/status/status_base.h"
#include <ctemplate/template.h>
#include <httplib.h>
#include <prometheus/text_serializer.h>
#include <sstream>
#include "services/common/system_info.h"
#include "absl/log/log.h"
#include "templates/base.h"

namespace watzdb {

StatusServerBase::StatusServerBase(const std::string& title, const WebConfig& config)
    : title_(title), config_(config) {
    http_svr_ = std::make_unique<httplib::Server>();
    try {
        ctemplate::StringToTemplateCache("base", templates::base, templates::base_size, ctemplate::DO_NOT_STRIP);
    } catch (...) {}
}

StatusServerBase::~StatusServerBase() {
    Stop();
}

void StatusServerBase::AddModule(std::shared_ptr<StatusModule> module) {
    modules_.push_back(module);
}

void StatusServerBase::SetRegistry(std::shared_ptr<prometheus::Registry> registry) {
    registry_ = registry;
}

void StatusServerBase::Start() {
    running_ = true;
    SetupRoutes();
    http_thread_ = std::thread([this]() {
        SystemInfo::SetThreadName("http");
        LOG(INFO) << title_ << " (HTTP) listening on port " << config_.port();
        
        // Apply WebConfig settings
        if (config_.num_threads() > 0) {
            int32_t num_threads = config_.num_threads();
            http_svr_->new_task_queue = [num_threads] { return new httplib::ThreadPool(num_threads); };
        }
        
        if (config_.keep_alive_timeout_sec() > 0) {
            http_svr_->set_keep_alive_timeout(config_.keep_alive_timeout_sec());
        }
        
        if (config_.read_timeout_sec() > 0) {
            http_svr_->set_read_timeout(config_.read_timeout_sec(), 0);
        }
        
        if (config_.write_timeout_sec() > 0) {
            http_svr_->set_write_timeout(config_.write_timeout_sec(), 0);
        }

        if (!http_svr_->listen("0.0.0.0", config_.port())) {
            LOG(ERROR) << "Failed to start HTTP server on port " << config_.port();
        }
    });
}

void StatusServerBase::Stop() {
    if (!running_) return;
    running_ = false;
    if (http_svr_) http_svr_->stop();
    if (http_thread_.joinable()) {
        http_thread_.join();
    }
}

void StatusServerBase::SetupRoutes() {
    if (!http_svr_) return;
    http_svr_->Get("/", [this](const httplib::Request&, httplib::Response& res) {
        res.set_redirect("/status");
    });

    for (const auto& mod : modules_) {
        std::string path = "/" + mod->GetModuleId();
        http_svr_->Get(path, [this, mod](const httplib::Request& req, httplib::Response& res) {
            SystemInfo::Get().GetProcessInfo(); // Trigger update
            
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
                res.set_content(RenderPage(mod->GetModuleId(), req), "text/html");
            }
        });
    }

    // Explicitly add /status route if not already present, to avoid 404 on default redirect
    bool has_status = false;
    for (const auto& mod : modules_) {
        if (mod->GetModuleId() == "status") {
            has_status = true;
            break;
        }
    }
    if (!has_status && !modules_.empty()) {
        http_svr_->Get("/status", [this](const httplib::Request& req, httplib::Response& res) {
            res.set_content(RenderPage(modules_[0]->GetModuleId(), req), "text/html");
        });
    }

    http_svr_->Get("/metrics", [this](const httplib::Request&, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        if (registry_) {
            prometheus::TextSerializer serializer;
            std::stringstream ss;
            serializer.Serialize(ss, registry_->Collect());
            res.set_content(ss.str(), "text/plain");
        } else {
            res.set_content("# No metrics available\n", "text/plain");
        }
    });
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
