#include "services/common/status/raft_module.h"
#include <ctemplate/template.h>
#include "services/common/system_info.h"
#include "templates/raft_info.h"
#include "absl/log/log.h"

namespace watzdb {

std::string RaftStatusModule::GetModuleName() const { return "Raft"; }
std::string RaftStatusModule::GetModuleId() const { return "raft"; }

std::string RaftStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("raft", templates::raft_info, templates::raft_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("raft_dict");
    auto status = RaftStatusManager::Get().GetStatus();
    auto participants = SystemInfo::Get().GetRaftParticipants();
    auto leader = SystemInfo::Get().GetRaftLeader();
    
    dict.SetValue("ROLE", status.role.empty() ? "Unknown" : status.role);
    dict.SetValue("TERM", std::to_string(status.term));
    dict.SetValue("COMMIT_INDEX", std::to_string(status.commit_index));
    dict.SetValue("ELECTION_COUNT", std::to_string(status.election_count));
    
    for (const auto& pair : participants) {
        ctemplate::TemplateDictionary* p_dict = dict.AddSectionDictionary("PARTICIPANTS");
        p_dict->SetValue("RAFT_ADDR", pair.first);
        if (!pair.second.web_url.empty()) {
            p_dict->SetValue("WEB_URL", pair.second.web_url);
            p_dict->ShowSection("WEB_URL_LINK");
        } else {
            p_dict->ShowSection("NO_WEB_URL");
        }
        if (!pair.second.rpc_addr.empty()) p_dict->SetValue("RPC_ADDR", pair.second.rpc_addr);
        if (!pair.second.prom_url.empty()) p_dict->SetValue("PROM_URL", pair.second.prom_url);
        
        if (pair.first == leader) {
            p_dict->SetValue("ROLE_TAG", "<span class=\"tag is-success\">LEADER</span>");
        } else {
            p_dict->SetValue("ROLE_TAG", "Follower");
        }
    }
    
    for (auto it = status.events.rbegin(); it != status.events.rend(); ++it) {
        ctemplate::TemplateDictionary* e_dict = dict.AddSectionDictionary("EVENTS");
        e_dict->SetValue("TIME", it->time);
        e_dict->SetValue("EVENT", it->event);
    }
    
    std::string output;
    bool ok = ctemplate::ExpandTemplate("raft", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand raft template";
    return output;
}

} // namespace watzdb
