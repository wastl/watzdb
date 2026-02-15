#ifndef WATZDB_SERVICES_COMMON_STATUS_PAGE_H
#define WATZDB_SERVICES_COMMON_STATUS_PAGE_H

#include <string>
#include <vector>
#include <google/protobuf/message.h>
#include "services/common/system_info.h"

namespace watzdb {

struct RpcRequestInfo {
    std::string service;
    std::string method;
    std::string start_time;
    double latency_ms;
    std::string status;
    std::string request_text;
    std::string response_text;
};

struct RpcStats {
    std::string service;
    std::string method;
    long call_count;
    long error_count;
    double avg_latency_ms;
};

class StatusPage {
public:
    static std::string GetStatusHtml(const std::string& title, const google::protobuf::Message& config, const std::string& extra_html = "");
    static std::string GetRaftHtml(const std::string& title, const SystemInfo::RaftStatus& raft_status, const std::map<std::string, SystemInfo::RaftParticipant>& participants, const std::string& leader);
    static std::string GetRpcHtml(const std::string& title, const std::vector<RpcStats>& stats, const std::vector<RpcRequestInfo>& incoming, const std::vector<RpcRequestInfo>& outgoing);
    static std::string GetNavbar(const std::string& current_page);
    static std::string GetLogsHtml(const std::string& title, const std::string& log_content);

private:
    static std::string GetHeader(const std::string& title);
    static std::string GetFooter();
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_PAGE_H
