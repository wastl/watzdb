#ifndef WATZDB_SERVICES_COMMON_SYSTEM_INFO_H
#define WATZDB_SERVICES_COMMON_SYSTEM_INFO_H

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

private:
    SystemInfo();
    
    std::chrono::system_clock::time_point start_time_;
    std::vector<std::string> args_;
    mutable std::mutex mutex_;
    std::map<int, std::string> listening_ports_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_SYSTEM_INFO_H
