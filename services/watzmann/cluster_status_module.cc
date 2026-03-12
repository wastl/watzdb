#include "services/watzmann/cluster_status_module.h"
#include "services/watzmann/watzmann_service.h"
#include "build_version.h"
#include <ctemplate/template.h>
#include "templates/cluster_info.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"
#include <map>
#include <vector>

namespace watzdb {

ClusterStatusModule::ClusterStatusModule(WatzmannServiceImpl* service) : service_(service) {}

std::string ClusterStatusModule::GetModuleName() const { return "Cluster"; }
std::string ClusterStatusModule::GetModuleId() const { return "cluster"; }

std::string ClusterStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("cluster", templates::cluster_info, templates::cluster_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("cluster_dict");
    auto watzlets = service_->GetWatzlets();
    auto watzups = service_->GetWatzups();
    auto now = std::chrono::system_clock::now();

    // Group watzlets by shard id
    std::map<int32_t, std::vector<WatzletInfo>> by_shard;
    for (const auto& [addr, info] : watzlets) {
        by_shard[info.shard_id].push_back(info);
    }

    for (const auto& [shard_id, members] : by_shard) {
        ctemplate::TemplateDictionary* s_dict = dict.AddSectionDictionary("SHARDS");
        s_dict->SetValue("SHARD_ID", std::to_string(shard_id));
        for (const auto& info : members) {
            ctemplate::TemplateDictionary* m_dict = s_dict->AddSectionDictionary("MEMBERS");
            m_dict->SetValue("ADDRESS", info.grpc_address);
            m_dict->SetValue("UUID", info.uuid);
            m_dict->SetValue("RAFT_ROLE", info.is_leader ? "<span class=\"tag is-link\">Leader</span>" : "<span class=\"tag\">Follower</span>");
            std::string data_role = (info.role == "WITNESS") ? "<span class=\"tag is-warning\">Witness</span>" : "<span class=\"tag is-info\">Replica</span>";
            m_dict->SetValue("DATA_ROLE", data_role);
            m_dict->SetValue("KEYS", std::to_string(info.num_keys));
            m_dict->SetValue("SIZE", std::to_string(info.data_size));

            auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
            m_dict->SetValue("LAST_SEEN", std::to_string(diff) + "s ago");
            if (diff < 15) {
                m_dict->ShowSection("HEALTHY");
            } else if (diff < 30) {
                m_dict->ShowSection("LAGGING");
            } else {
                m_dict->ShowSection("MISSING");
            }
            if (info.build_version.empty()) {
                m_dict->ShowSection("VERSION_UNKNOWN");
            } else if (info.build_version == kBuildVersion) {
                m_dict->ShowSection("VERSION_MATCH");
            } else {
                m_dict->ShowSection("VERSION_MISMATCH");
            }
            m_dict->SetValue("BUILD_VERSION", info.build_version);
            m_dict->SetValue("LINK", "http://" + info.web_address + "/status");
        }
    }

    // Watzups table remains flat
    for (const auto& [id_str, info] : watzups) {
        ctemplate::TemplateDictionary* w_dict = dict.AddSectionDictionary("WATZUPS");
        w_dict->SetValue("ID", std::to_string(info.id));
        w_dict->SetValue("UUID", info.uuid);
        w_dict->SetValue("ADDRESS", info.grpc_address);
        w_dict->SetValue("REST_ADDRESS", info.web_address);
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        w_dict->SetValue("LAST_SEEN", std::to_string(diff) + "s ago");
        if (diff < 15) {
            w_dict->ShowSection("HEALTHY");
        } else if (diff < 30) {
            w_dict->ShowSection("LAGGING");
        } else {
            w_dict->ShowSection("MISSING");
        }
        if (info.build_version.empty()) {
            w_dict->ShowSection("VERSION_UNKNOWN");
        } else if (info.build_version == kBuildVersion) {
            w_dict->ShowSection("VERSION_MATCH");
        } else {
            w_dict->ShowSection("VERSION_MISMATCH");
        }
        w_dict->SetValue("BUILD_VERSION", info.build_version);
        w_dict->SetValue("LINK", "http://" + info.web_address + "/status");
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

    // Group by shard for JSON as requested
    std::map<int32_t, std::vector<WatzletInfo>> by_shard;
    for (const auto& [addr, info] : watzlets) {
        by_shard[info.shard_id].push_back(info);
    }

    std::stringstream ss;
    ss << "{\"shards\":[";
    bool first_shard = true;
    for (const auto& [shard_id, members] : by_shard) {
        if (!first_shard) ss << ",";
        first_shard = false;
        ss << "{\"shard_id\":" << shard_id << ", \"members\":[";
        bool first_member = true;
        for (const auto& info : members) {
            if (!first_member) ss << ",";
            first_member = false;
            auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
            ss << absl::StrFormat(R"({"address":"%s", "uuid":"%s", "is_leader":%s, "role":"%s", "num_keys":%lld, "data_size":%lld, "last_seen_seconds_ago":%lld})",
                info.grpc_address, info.uuid, info.is_leader ? "true" : "false", info.role.c_str(), (long long)info.num_keys, (long long)info.data_size, (long long)diff);
        }
        ss << "]}";
    }
    ss << "], \"watzups\":[";
    bool first = true;
    for (const auto& [id_str, info] : watzups) {
        if (!first) ss << ",";
        first = false;
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        ss << absl::StrFormat(R"({"id":%d, "uuid":"%s", "address":"%s", "last_seen_seconds_ago":%lld})",
            info.id, info.uuid, info.grpc_address, (long long)diff);
    }
    ss << "]}";
    return ss.str();
}

} // namespace watzdb
