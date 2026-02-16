#include "services/common/status/cluster_module.h"
#include "services/watzmann/watzmann_service.h"
#include <ctemplate/template.h>
#include "templates/cluster_info.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"

namespace watzdb {

ClusterStatusModule::ClusterStatusModule(WatzmannServiceImpl* service) : service_(service) {}

std::string ClusterStatusModule::GetModuleName() const { return "Cluster"; }
std::string ClusterStatusModule::GetModuleId() const { return "cluster"; }

std::string ClusterStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("cluster", templates::cluster_info, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("cluster_dict");
    auto watzlets = service_->GetWatzlets();
    auto watzups = service_->GetWatzups();
    auto now = std::chrono::system_clock::now();
    
    for (const auto& [addr, info] : watzlets) {
        ctemplate::TemplateDictionary* w_dict = dict.AddSectionDictionary("WATZLETS");
        w_dict->SetValue("SHARD_ID", std::to_string(info.id));
        w_dict->SetValue("ADDRESS", info.address);
        w_dict->SetValue("ROLE", info.is_leader ? "<b>Leader</b>" : "Follower");
        w_dict->SetValue("KEYS", std::to_string(info.num_keys));
        w_dict->SetValue("SIZE", std::to_string(info.data_size));
        
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        w_dict->SetValue("LAST_SEEN", std::to_string(diff) + "s ago");
        
        if (diff < 15) {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-success\">Healthy</span>");
        } else if (diff < 30) {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-warning\">Lagging</span>");
        } else {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-danger\">Missing</span>");
        }
        
        std::string web_addr = info.address;
        size_t colon = web_addr.find(':');
        if (colon != std::string::npos) {
            web_addr = web_addr.substr(0, colon + 1) + std::to_string(info.web_port);
        }
        w_dict->SetValue("LINK", "http://" + web_addr + "/status");
    }
    
    for (const auto& [id_str, info] : watzups) {
        ctemplate::TemplateDictionary* w_dict = dict.AddSectionDictionary("WATZUPS");
        w_dict->SetValue("ID", std::to_string(info.id));
        w_dict->SetValue("ADDRESS", info.address);
        
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        w_dict->SetValue("LAST_SEEN", std::to_string(diff) + "s ago");
        
        if (diff < 15) {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-success\">Healthy</span>");
        } else if (diff < 30) {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-warning\">Lagging</span>");
        } else {
            w_dict->SetValue("STATUS_TAG", "<span class=\"tag is-danger\">Missing</span>");
        }
        
        std::string web_addr = info.address;
        size_t colon = web_addr.find(':');
        if (colon != std::string::npos) {
            web_addr = web_addr.substr(0, colon + 1) + std::to_string(info.web_port);
        }
        w_dict->SetValue("LINK", "http://" + web_addr + "/status");
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("cluster", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand cluster template";
    return output;
}

std::string ClusterStatusModule::GetJson() {
    auto watzlets = service_->GetWatzlets();
    auto watzups = service_->GetWatzups();
    auto now = std::chrono::system_clock::now();

    LOG(INFO) << "Watzmann: Reporting " << watzlets.size() << " watzlets and " << watzups.size() << " watzups";

    std::stringstream ss;
    ss << "{\"watzlets\":[";
    bool first = true;
    for (const auto& [addr, info] : watzlets) {
        if (!first) ss << ",";
        first = false;
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        ss << absl::StrFormat(R"({"shard_id":%d, "address":"%s", "is_leader":%s, "num_keys":%lld, "data_size":%lld, "last_seen_seconds_ago":%lld})",
            info.id, info.address, info.is_leader ? "true" : "false", (long long)info.num_keys, (long long)info.data_size, (long long)diff);
    }
    ss << "], \"watzups\":[";
    first = true;
    for (const auto& [id_str, info] : watzups) {
        if (!first) ss << ",";
        first = false;
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        ss << absl::StrFormat(R"({"id":%d, "address":"%s", "last_seen_seconds_ago":%lld})",
            info.id, info.address, (long long)diff);
    }
    ss << "]}";
    return ss.str();
}

} // namespace watzdb
