#include "services/common/status_page.h"
#include <sstream>
#include <google/protobuf/text_format.h>
#include <iomanip>

namespace watzdb {

std::string StatusPage::GetHeader(const std::string& title) {
    std::stringstream ss;
    ss << "<!DOCTYPE html><html><head>"
       << "<meta charset=\"utf-8\">"
       << "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
       << "<title>" << title << "</title>"
       << "<link rel=\"stylesheet\" href=\"https://cdn.jsdelivr.net/npm/bulma@1.0.2/css/bulma.min.css\">"
       << "</head><body>"
       << GetNavbar(title)
       << "<section class=\"section\"><div class=\"container\">"
       << "<h1 class=\"title\">" << title << "</h1>";
    return ss.str();
}

std::string StatusPage::GetNavbar(const std::string& current_page) {
    std::stringstream ss;
    ss << "<nav class=\"navbar is-dark\" role=\"navigation\" aria-label=\"main navigation\">"
       << "  <div class=\"navbar-brand\">"
       << "    <a class=\"navbar-item\" href=\"/\"><strong>WatzDB</strong></a>"
       << "  </div>"
       << "  <div class=\"navbar-menu\">"
       << "    <div class=\"navbar-start\">"
       << "      <a class=\"navbar-item\" href=\"/status\">Status</a>"
       << "      <a class=\"navbar-item\" href=\"/rpc\">RPCs</a>";
    
    // Auto-detect service by binary name for extra links
    auto binary = SystemInfo::Get().GetBinaryPath();
    if (binary.find("watzmann") != std::string::npos) {
        ss << "      <a class=\"navbar-item\" href=\"/cluster\">Cluster</a>"
           << "      <a class=\"navbar-item\" href=\"/raft\">Raft</a>";
    } else if (binary.find("watzlet") != std::string::npos) {
        ss << "      <a class=\"navbar-item\" href=\"/raft\">Raft</a>";
    } else if (binary.find("watzup") != std::string::npos) {
        ss << "      <a class=\"navbar-item\" href=\"/config\">Config</a>"
           << "      <a class=\"navbar-item\" href=\"/query\">Query</a>";
    }
    
    ss << "    </div>"
       << "  </div>"
       << "</nav>";
    return ss.str();
}

std::string StatusPage::GetFooter() {
    return "</div></section></body></html>";
}

std::string StatusPage::GetStatusHtml(const std::string& title, const google::protobuf::Message& config, const std::string& extra_html) {
    std::stringstream ss;
    ss << GetHeader(title);
    
    auto& sys = SystemInfo::Get();
    auto proc = sys.GetProcessInfo();
    
    // Startup Info
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Startup Information</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<ul>"
       << "<li><strong>Binary:</strong> " << sys.GetBinaryPath() << "</li>"
       << "<li><strong>Command Line:</strong> <code>" << sys.GetCommandLine() << "</code></li>"
       << "<li><strong>Uptime:</strong> " << proc.uptime << "</li>";
    if (!sys.GetWatzmannUrl().empty()) {
        ss << "<li><strong>Watzmann UI:</strong> <a href=\"" << sys.GetWatzmannUrl() << "\">" << sys.GetWatzmannUrl() << "</a></li>";
    }
    ss << "</ul>"
       << "<h5>Config Proto</h5>"
       << "<pre>";
    std::string config_str;
    google::protobuf::TextFormat::PrintToString(config, &config_str);
    ss << config_str << "</pre></div></div></div>";
    
    // Process Info
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Process Information</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<ul>"
       << "<li><strong>PID:</strong> " << proc.pid << "</li>"
       << "<li><strong>User/Group:</strong> " << proc.user << "/" << proc.group << "</li>"
       << "<li><strong>CPU Usage:</strong> " << std::fixed << std::setprecision(2) << proc.cpu_usage << " seconds (total)</li>"
       << "<li><strong>Memory RSS:</strong> " << proc.mem_rss / 1024 / 1024 << " MB</li>"
       << "<li><strong>Memory VSS:</strong> " << proc.mem_vss / 1024 / 1024 << " MB</li>"
       << "</ul></div></div></div>";

    // Storage Info
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Storage</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<ul>";
    if (!sys.GetLogFile().empty()) {
        ss << "<li><strong>Log File:</strong> <code>" << sys.GetLogFile() << "</code> [<a href=\"/logs\">View Logs</a>]</li>";
    }
    if (!sys.GetDbPath().empty()) {
        ss << "<li><strong>Database (RocksDB):</strong> <code>" << sys.GetDbPath() << "</code></li>";
    }
    if (!sys.GetRaftLogPath().empty()) {
        ss << "<li><strong>RAFT Log:</strong> <code>" << sys.GetRaftLogPath() << "</code></li>";
    }
    ss << "</ul></div></div></div>";

    // Monitoring Info
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Monitoring</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<ul>";
    if (sys.GetPrometheusPort() > 0) {
        ss << "<li><strong>Prometheus Metrics:</strong> <a href=\"http://localhost:" << sys.GetPrometheusPort() << "/metrics\">localhost:" << sys.GetPrometheusPort() << "/metrics</a></li>";
    }
    ss << "</ul></div></div></div>";
       
    // Network Info
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Networking</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">";

    ss << "<h5>Listening Ports</h5>"
       << "<table class=\"table is-fullwidth\"><thead><tr><th>Label</th><th>Address</th><th>Port</th></tr></thead><tbody>";
    for (const auto& iface : sys.GetListeningPorts()) {
        ss << "<tr><td>" << iface.label << "</td><td>" << iface.address << "</td><td>" << iface.port << "</td></tr>";
    }
    ss << "</tbody></table>"
       << "<h5>Active TCP Connections</h5>"
       << "<table class=\"table is-striped is-narrow is-fullwidth\"><thead><tr><th>Local</th><th>Remote</th><th>State</th></tr></thead><tbody>";
    for (const auto& conn : sys.GetTcpConnections()) {
        ss << "<tr><td>" << conn.local_address << ":" << conn.local_port << "</td>"
           << "<td>" << conn.remote_address << ":" << conn.remote_port << "</td>"
           << "<td>" << conn.state << "</td></tr>";
    }
    ss << "</tbody></table></div></div></div>";

    // Threads
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Threads</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<table class=\"table is-fullwidth\"><thead><tr><th>TID</th><th>Name</th></tr></thead><tbody>";
    for (const auto& thread : sys.GetThreadInfo()) {
        ss << "<tr><td>" << thread.tid << "</td><td>" << thread.name << "</td></tr>";
    }
    ss << "</tbody></table></div></div></div>";
    
    if (!extra_html.empty()) {
        ss << extra_html;
    }
    
    ss << GetFooter();
    return ss.str();
}

std::string StatusPage::GetRaftHtml(const std::string& title, const SystemInfo::RaftStatus& raft_status, const std::map<std::string, SystemInfo::RaftParticipant>& participants, const std::string& leader) {
    std::stringstream ss;
    ss << GetHeader(title);

    ss << "<div class=\"columns\"><div class=\"column\">";

    // RAFT Overview
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">RAFT Overview</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<ul>"
       << "<li><strong>Role:</strong> " << (raft_status.role.empty() ? "Unknown" : raft_status.role) << "</li>"
       << "<li><strong>Current Term:</strong> " << raft_status.term << "</li>"
       << "<li><strong>Commit Index:</strong> " << raft_status.commit_index << "</li>"
       << "<li><strong>Election Count:</strong> " << raft_status.election_count << "</li>"
       << "</ul></div></div></div>";

    // Participants
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">RAFT Cluster Participants</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<table class=\"table is-fullwidth is-striped\"><thead><tr><th>Address</th><th>Endpoints</th><th>Role</th></tr></thead><tbody>";
    for (const auto& pair : participants) {
        const std::string& raft_addr = pair.first;
        const auto& p = pair.second;
        ss << "<tr><td>";
        if (!p.web_url.empty()) {
            ss << "<a href=\"" << p.web_url << "\">" << raft_addr << "</a>";
        } else {
            ss << raft_addr;
        }
        ss << "</td><td>";
        if (!p.rpc_addr.empty()) ss << "<span class=\"tag is-info is-light mr-1\">RPC: " << p.rpc_addr << "</span>";
        if (!p.web_url.empty()) ss << "<a href=\"" << p.web_url << "\" class=\"tag is-link is-light mr-1\">Web UI</a>";
        if (!p.prom_url.empty()) ss << "<a href=\"" << p.prom_url << "\" class=\"tag is-warning is-light mr-1\">Prometheus</a>";
        ss << "</td><td>";
        if (raft_addr == leader) {
            ss << "<span class=\"tag is-success\">LEADER</span>";
        } else {
            ss << "Follower";
        }
        ss << "</td></tr>";
    }
    ss << "</tbody></table></div></div></div>";

    ss << "</div><div class=\"column\">";

    // Recent Events
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">Recent RAFT Events</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<table class=\"table is-fullwidth is-striped is-narrow\">"
       << "<thead><tr><th>Time</th><th>Event</th></tr></thead><tbody>";
    if (raft_status.events.empty()) {
        ss << "<tr><td colspan=\"2\">No events recorded yet.</td></tr>";
    } else {
        // Show in reverse order (newest first)
        for (auto it = raft_status.events.rbegin(); it != raft_status.events.rend(); ++it) {
            ss << "<tr><td>" << it->time << "</td><td>" << it->event << "</td></tr>";
        }
    }
    ss << "</tbody></table></div></div></div>";

    ss << "</div></div>";

    ss << GetFooter();
    return ss.str();
}

std::string StatusPage::GetRpcHtml(const std::string& title, const std::vector<RpcStats>& stats, const std::vector<RpcRequestInfo>& incoming, const std::vector<RpcRequestInfo>& outgoing) {
    std::stringstream ss;
    ss << GetHeader(title);
    
    ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">RPC Statistics</p></header>"
       << "<div class=\"card-content\"><div class=\"content\">"
       << "<table class=\"table is-fullwidth\"><thead><tr><th>Service</th><th>Method</th><th>Calls</th><th>Errors</th><th>Avg Latency</th></tr></thead><tbody>";
    for (const auto& s : stats) {
        ss << "<tr><td>" << s.service << "</td><td>" << s.method << "</td><td>" << s.call_count << "</td><td>" 
           << s.error_count << "</td><td>" << std::fixed << std::setprecision(2) << s.avg_latency_ms << " ms</td></tr>";
    }
    ss << "</tbody></table></div></div></div>";
    
    auto render_requests = [&](const std::string& section_title, const std::vector<RpcRequestInfo>& requests) {
        ss << "<div class=\"card mb-4\"><header class=\"card-header\"><p class=\"card-header-title\">" << section_title << "</p></header>"
           << "<div class=\"card-content\"><div class=\"content\">";
        if (requests.empty()) {
            ss << "<p>No requests recorded yet.</p>";
        }
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& r = requests[i];
            ss << "<div class=\"box\">"
               << "<strong>" << r.service << "/" << r.method << "</strong> - " << r.status << " (" << r.latency_ms << " ms) at " << r.start_time << "<br/>"
               << "<details><summary>Request/Response</summary>"
               << "<div class=\"columns\"><div class=\"column\"><h6>Request</h6><pre>" << r.request_text << "</pre></div>"
               << "<div class=\"column\"><h6>Response</h6><pre>" << r.response_text << "</pre></div></div>"
               << "</details></div>";
        }
        ss << "</div></div></div>";
    };

    render_requests("Last 5 Incoming Requests", incoming);
    render_requests("Last 5 Outgoing Requests", outgoing);
    
    ss << GetFooter();
    return ss.str();
}

std::string StatusPage::GetLogsHtml(const std::string& title, const std::string& log_content) {
    std::stringstream ss;
    ss << GetHeader(title);
    ss << "<div class=\"card\"><header class=\"card-header\"><p class=\"card-header-title\">Application Logs</p></header>"
       << "<div class=\"card-content\"><pre style=\"white-space: pre-wrap; word-wrap: break-word; background-color: #f5f5f5; padding: 10px; border-radius: 4px; font-family: monospace;\">"
       << log_content << "</pre></div></div>";
    ss << GetFooter();
    return ss.str();
}

} // namespace watzdb
