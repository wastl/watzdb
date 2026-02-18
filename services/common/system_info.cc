#include "services/common/system_info.h"
#include <unistd.h>
#include <pwd.h>
#include <grp.h>
#include <fstream>
#include <sstream>
#include <iostream>
#include <iomanip>
#include <dirent.h>
#include <arpa/inet.h>

#include <thread>
#include <atomic>
#include "absl/log/log.h"
#include <sys/stat.h>
#include <filesystem>
#include <sys/prctl.h>
#include <pthread.h>

namespace watzdb {

SystemInfo& SystemInfo::Get() {
    static SystemInfo instance;
    return instance;
}

SystemInfo::SystemInfo() : start_time_(std::chrono::system_clock::now()) {}

void SystemInfo::Initialize(int argc, char** argv) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (int i = 0; i < argc; ++i) {
        args_.push_back(argv[i]);
    }
}

std::string SystemInfo::GetUptime() const {
    auto now = std::chrono::system_clock::now();
    auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - start_time_).count();
    
    int days = diff / (24 * 3600);
    diff %= (24 * 3600);
    int hours = diff / 3600;
    diff %= 3600;
    int minutes = diff / 60;
    int seconds = diff % 60;

    std::stringstream ss;
    if (days > 0) ss << days << "d ";
    if (hours > 0) ss << hours << "h ";
    if (minutes > 0) ss << minutes << "m ";
    ss << seconds << "s";
    return ss.str();
}

std::string SystemInfo::GetBinaryPath() const {
    char result[PATH_MAX];
    ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
    return std::string(result, (count > 0) ? count : 0);
}

std::string SystemInfo::GetCommandLine() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::stringstream ss;
    for (size_t i = 0; i < args_.size(); ++i) {
        ss << args_[i] << (i == args_.size() - 1 ? "" : " ");
    }
    return ss.str();
}

ProcessInfo SystemInfo::GetProcessInfo() const {
    ProcessInfo info;
    info.pid = getpid();
    
    struct passwd* pw = getpwuid(getuid());
    info.user = pw ? pw->pw_name : std::to_string(getuid());
    
    struct group* gr = getgrgid(getgid());
    info.group = gr ? gr->gr_name : std::to_string(getgid());
    
    // Read CPU and Memory from /proc/self/stat and /proc/self/statm
    std::ifstream stat_file("/proc/self/stat");
    std::string line;
    if (std::getline(stat_file, line)) {
        std::stringstream ss(line);
        std::string dummy;
        for (int i = 0; i < 13; ++i) ss >> dummy;
        unsigned long utime, stime;
        ss >> utime >> stime;
        // This is a very simplified CPU usage calculation. 
        // For real usage we need two samples. 
        // For status page, maybe just showing total time or keeping last sample.
        info.cpu_usage = (double)(utime + stime) / sysconf(_SC_CLK_TCK);
    }
    
    std::ifstream statm_file("/proc/self/statm");
    if (statm_file >> info.mem_vss >> info.mem_rss) {
        long page_size = sysconf(_SC_PAGESIZE);
        info.mem_vss *= page_size;
        info.mem_rss *= page_size;
    }
    
    info.uptime = GetUptime();
    
    return info;
}

void SystemInfo::AddListeningPort(const std::string& label, int port) {
    std::lock_guard<std::mutex> lock(mutex_);
    listening_ports_[port] = label;
}

std::vector<NetworkInterface> SystemInfo::GetListeningPorts() const {
    std::vector<NetworkInterface> interfaces;
    std::lock_guard<std::mutex> lock(mutex_);
    // We can't easily find all local IPs without more complex logic, 
    // but we can list the ports we know we are listening on.
    for (const auto& [port, label] : listening_ports_) {
        interfaces.push_back({label, "0.0.0.0", port});
    }
    return interfaces;
}

static std::string HexToIp(const std::string& hex) {
    if (hex.length() != 8) return "unknown";
    uint32_t addr;
    std::stringstream ss;
    ss << std::hex << hex;
    ss >> addr;
    struct in_addr in;
    in.s_addr = addr;
    return inet_ntoa(in);
}

static int HexToPort(const std::string& hex) {
    int port;
    std::stringstream ss;
    ss << std::hex << hex;
    ss >> port;
    return port;
}

std::vector<TcpConnection> SystemInfo::GetTcpConnections() const {
    std::vector<TcpConnection> connections;
    
    // Find inodes of sockets belonging to this process
    std::set<std::string> socket_inodes;
    DIR* fd_dir = opendir("/proc/self/fd");
    if (fd_dir) {
        struct dirent* entry;
        while ((entry = readdir(fd_dir)) != nullptr) {
            if (entry->d_type == DT_LNK) {
                char link[PATH_MAX];
                std::string path = "/proc/self/fd/" + std::string(entry->d_name);
                ssize_t len = readlink(path.c_str(), link, sizeof(link) - 1);
                if (len != -1) {
                    link[len] = '\0';
                    std::string link_str(link);
                    if (link_str.find("socket:[") == 0 && link_str.length() > 9) {
                        socket_inodes.insert(link_str.substr(8, link_str.length() - 9));
                    }
                }
            }
        }
        closedir(fd_dir);
    }

    if (socket_inodes.empty()) return connections;

    std::ifstream tcp_file("/proc/net/tcp");
    std::string line;
    std::getline(tcp_file, line); // Skip header
    while (std::getline(tcp_file, line)) {
        std::stringstream ss(line);
        std::string dummy, local, remote, state_hex, inode;
        ss >> dummy >> local >> remote >> state_hex >> dummy >> dummy >> dummy >> dummy >> dummy >> inode;
        
        if (socket_inodes.find(inode) == socket_inodes.end()) {
            continue;
        }

        TcpConnection conn;
        size_t colon = local.find(':');
        conn.local_address = HexToIp(local.substr(0, colon));
        conn.local_port = HexToPort(local.substr(colon + 1));
        
        colon = remote.find(':');
        conn.remote_address = HexToIp(remote.substr(0, colon));
        conn.remote_port = HexToPort(remote.substr(colon + 1));
        
        static std::map<std::string, std::string> states = {
            {"01", "ESTABLISHED"}, {"02", "SYN_SENT"}, {"03", "SYN_RECV"},
            {"04", "FIN_WAIT1"}, {"05", "FIN_WAIT2"}, {"06", "TIME_WAIT"},
            {"07", "CLOSE"}, {"08", "CLOSE_WAIT"}, {"09", "LAST_ACK"},
            {"0A", "LISTEN"}, {"0B", "CLOSING"}
        };
        conn.state = states.count(state_hex) ? states[state_hex] : state_hex;
        
        connections.push_back(conn);
    }
    return connections;
}

std::vector<ThreadInfo> SystemInfo::GetThreadInfo() const {
    std::vector<ThreadInfo> threads;
    DIR* task_dir = opendir("/proc/self/task");
    if (task_dir) {
        struct dirent* entry;
        while ((entry = readdir(task_dir)) != nullptr) {
            if (entry->d_name[0] == '.') continue;
            std::string tid_str = entry->d_name;
            int tid = std::stoi(tid_str);
            ThreadInfo info;
            info.tid = tid;
            
            std::ifstream comm_file("/proc/self/task/" + tid_str + "/comm");
            std::getline(comm_file, info.name);
            
            std::ifstream status_file("/proc/self/task/" + tid_str + "/status");
            std::string line;
            while (std::getline(status_file, line)) {
                if (line.compare(0, 6, "State:") == 0) {
                    info.state = line.substr(7);
                } else if (line.compare(0, 8, "VmStack:") == 0) {
                    std::stringstream ss(line.substr(9));
                    ss >> info.stack_usage;
                    info.stack_usage *= 1024; // convert to bytes
                }
            }
            threads.push_back(info);
        }
        closedir(task_dir);
    }
    return threads;
}

int SystemInfo::GetNumThreads() const {
    int count = 0;
    DIR* task_dir = opendir("/proc/self/task");
    if (task_dir) {
        struct dirent* entry;
        while ((entry = readdir(task_dir)) != nullptr) {
            if (entry->d_name[0] != '.') count++;
        }
        closedir(task_dir);
    }
    return count;
}

SystemInfo::StorageStats SystemInfo::GetStorageStats(const std::string& path) const {
    StorageStats stats;
    stats.path = path;
    if (path.empty()) return stats;

    try {
        if (std::filesystem::is_directory(path)) {
            for (const auto& entry : std::filesystem::recursive_directory_iterator(path)) {
                if (std::filesystem::is_regular_file(entry)) {
                    stats.size_bytes += std::filesystem::file_size(entry);
                    stats.file_count++;
                }
            }
        } else if (std::filesystem::exists(path)) {
            stats.size_bytes = std::filesystem::file_size(path);
            stats.file_count = 1;
        }
    } catch (...) {
        // Ignore errors for non-existent paths or permissions
    }
    return stats;
}

void SystemInfo::SetThreadName(const std::string& name) {
    if (name.empty()) return;
    // prctl is limited to 16 characters including null terminator
    std::string short_name = name.substr(0, 15);
    prctl(PR_SET_NAME, short_name.c_str(), 0, 0, 0);
    pthread_setname_np(pthread_self(), short_name.c_str());
}

void SystemInfo::Shutdown() {
    LOG(INFO) << "SystemInfo::Shutdown() called";
    if (shutdown_cb_) {
        std::atomic<bool> done{false};
        std::thread t([this, &done]() {
            shutdown_cb_();
            done.store(true);
        });
        
        // Give it 2 seconds to shut down gracefully
        auto start = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - start < std::chrono::seconds(2)) {
            if (done.load()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        
        if (done.load()) {
            LOG(INFO) << "Graceful shutdown completed";
            t.join();
        } else {
            LOG(WARNING) << "Shutdown timed out, forcing exit";
            t.detach();
        }
        _exit(0);
    } else {
        _exit(0);
    }
}

} // namespace watzdb
