#include <google/protobuf/text_format.h>
#include "services/common/status/status_page.h"
#include <iomanip>
#include <sstream>
#include <httplib.h>
#include "services/common/system_info.h"
#include "services/common/raft/raft_status.h"

namespace watzdb {

std::string StatusPage::Render() {
    std::stringstream ss;
    ss << "<!DOCTYPE html><html><head><title>" << title_ << "</title>";
    ss << "<style>body { font-family: sans-serif; margin: 20px; } table { border-collapse: collapse; width: 100%; } th, td { text-align: left; padding: 8px; border-bottom: 1px solid #ddd; } tr:hover {background-color: #f5f5f5;} th { background-color: #4CAF50; color: white; }</style>";
    ss << "</head><body>";
    ss << "<h1>" << title_ << "</h1>";

    for (auto& module : modules_) {
        ss << "<h2>" << module->GetModuleName() << "</h2>";
        ss << module->GetHtml();
    }

    ss << "</body></html>";
    return ss.str();
}

std::string SystemStatusModule::GetHtml() {
    std::stringstream ss;
    ss << "<table>";
    ss << "<tr><th>Key</th><th>Value</th></tr>";
    
    std::string config_str;
    if (config_) {
        google::protobuf::TextFormat::PrintToString(*config_, &config_str);
    }
    
    ss << "</table>";
    ss << "<h3>Configuration</h3>";
    ss << "<pre>" << config_str << "</pre>";
    return ss.str();
}

std::string RaftStatusModule::GetHtml() {
    auto status = RaftStatusManager::Get().GetStatus();
    std::stringstream ss;
    ss << "<table>";
    ss << "<tr><th>Key</th><th>Value</th></tr>";
    ss << "<tr><td>Term</td><td>" << status.term << "</td></tr>";
    ss << "<tr><td>Commit Index</td><td>" << status.commit_index << "</td></tr>";
    ss << "<tr><td>Role</td><td>" << status.role << "</td></tr>";
    ss << "</table>";

    ss << "<h3>Raft Events</h3>";
    ss << "<table><tr><th>Time</th><th>Event</th></tr>";
    for (auto it = status.events.rbegin(); it != status.events.rend(); ++it) {
        ss << "<tr><td>" << it->time << "</td><td>" << it->event << "</td></tr>";
    }
    ss << "</table>";

    auto participants = SystemInfo::Get().GetRaftParticipants();
    ss << "<h3>Cluster Participants</h3>";
    ss << "<table><tr><th>ID</th><th>Endpoint</th></tr>";
    for (auto const& [addr, p] : participants) {
        ss << "<tr><td>" << p.id << "</td><td>" << p.endpoint << "</td></tr>";
    }
    ss << "</table>";

    return ss.str();
}

std::string ClusterStatusModule::GetHtml() {
    auto watzlets = service_->GetWatzlets();
    std::stringstream ss;
    ss << "<table>";
    ss << "<tr><th>Shard ID</th><th>Address</th><th>Status</th><th>Last Seen</th></tr>";
    auto now = std::chrono::system_clock::now();
    for (auto const& [addr, info] : watzlets) {
        auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - info.last_seen).count();
        std::string status = (diff < 15) ? "ONLINE" : "OFFLINE";
        ss << "<tr><td>" << info.id << "</td><td>" << info.grpc_address << "</td><td>" << status << "</td><td>" << diff << "s ago</td></tr>";
    }
    ss << "</table>";
    return ss.str();
}

std::string RpcStatusModule::GetHtml() {
    return "<p>RPC metrics available via Prometheus.</p>";
}

std::string LogStatusModule::GetHtml() {
    std::stringstream ss;
    ss << "<p>Log Path: " << SystemInfo::Get().GetRaftLogPath() << "</p>";
    return ss.str();
}

} // namespace watzdb
