#ifndef WATZDB_SERVICES_COMMON_SYSTEM_INFO_H
#define WATZDB_SERVICES_COMMON_SYSTEM_INFO_H

#include <functional>
#include <string>
#include <vector>
#include <chrono>
#include <set>
#include <map>
#include <mutex>
#include <chrono>

namespace watzdb {

struct ProcessInfo {
    int pid;
    std::string user;
    std::string group;
    double cpu_usage;
    long mem_rss; // in bytes
    long mem_vss; // in bytes
    std::string uptime;
};

struct NetworkInterface {
    std::string label;
    std::string address;
    int port;
};

struct TcpConnection {
    std::string local_address;
    int local_port;
    std::string remote_address;
    int remote_port;
    std::string state;
};

struct ThreadInfo {
    int tid;
    std::string name;
};

class SystemInfo {
public:
    static SystemInfo& Get();

    void Initialize(int argc, char** argv);

    std::chrono::system_clock::time_point GetStartTime() const { return start_time_; }
    std::string GetUptime() const;
    std::string GetBinaryPath() const;
    std::string GetCommandLine() const;

    ProcessInfo GetProcessInfo() const;
    std::vector<NetworkInterface> GetListeningPorts() const;
    std::vector<TcpConnection> GetTcpConnections() const;
    std::vector<ThreadInfo> GetThreadInfo() const;
    int GetNumThreads() const;

    void AddListeningPort(const std::string& label, int port);

    void SetLogFile(const std::string& path) { log_file_ = path; }
    std::string GetLogFile() const { return log_file_; }

    void SetDbPath(const std::string& path) { db_path_ = path; }
    std::string GetDbPath() const { return db_path_; }

    void SetRaftLogPath(const std::string& path) { raft_log_path_ = path; }
    std::string GetRaftLogPath() const { return raft_log_path_; }

    void SetPrometheusPort(int port) { prom_port_ = port; }
    int GetPrometheusPort() const { return prom_port_; }

    void SetWatzmannUrl(const std::string& url) { watzmann_url_ = url; }
    std::string GetWatzmannUrl() const { return watzmann_url_; }

    void SetRaftLeader(const std::string& addr) {
        std::lock_guard<std::mutex> lock(mutex_);
        raft_leader_ = addr;
    }
    std::string GetRaftLeader() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return raft_leader_;
    }

    struct RaftParticipant {
        std::string raft_addr;
        std::string rpc_addr;
        std::string web_url;
        std::string prom_url;
    };

    void SetRaftParticipants(const std::map<std::string, RaftParticipant>& participants) {
        std::lock_guard<std::mutex> lock(mutex_);
        raft_participants_ = participants;
    }

    void AddRaftParticipant(const std::string& raft_addr, const RaftParticipant& p) {
        std::lock_guard<std::mutex> lock(mutex_);
        raft_participants_[raft_addr] = p;
    }
    std::map<std::string, RaftParticipant> GetRaftParticipants() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return raft_participants_;
    }

    struct RaftEvent {
        std::string time;
        std::string event;
    };

    struct RaftStatus {
        int term = 0;
        int commit_index = 0;
        int election_count = 0;
        std::string role;
        std::vector<RaftEvent> events;
    };

    void UpdateRaftStatus(const RaftStatus& status) {
        std::lock_guard<std::mutex> lock(mutex_);
        raft_status_ = status;
    }

    RaftStatus GetRaftStatus() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return raft_status_;
    }

    void AddRaftEvent(const std::string& event) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto now = std::chrono::system_clock::now();
        auto in_time_t = std::chrono::system_clock::to_time_t(now);
        std::stringstream ss;
        ss << std::put_time(std::localtime(&in_time_t), "%Y-%m-%d %X");
        raft_status_.events.push_back({ss.str(), event});
        if (raft_status_.events.size() > 20) {
            raft_status_.events.erase(raft_status_.events.begin());
        }
    }

    void SetShutdownCallback(std::function<void()> cb) { shutdown_cb_ = cb; }
    void Shutdown();

private:
    SystemInfo();
    
    std::chrono::system_clock::time_point start_time_;
    std::vector<std::string> args_;
    mutable std::mutex mutex_;
    std::map<int, std::string> listening_ports_;

    std::string log_file_;
    std::string db_path_;
    std::string raft_log_path_;
    int prom_port_ = 0;
    std::string watzmann_url_;
    std::string raft_leader_;
    std::map<std::string, RaftParticipant> raft_participants_;
    RaftStatus raft_status_;
    std::function<void()> shutdown_cb_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_SYSTEM_INFO_H
