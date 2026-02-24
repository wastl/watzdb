#ifndef WATZDB_SERVICES_COMMON_NET_UTIL_H
#define WATZDB_SERVICES_COMMON_NET_UTIL_H

#include <string>
#include <vector>
#include <netdb.h>
#include <arpa/inet.h>
#include <cstring>
#include "absl/log/log.h"

#include <thread>
#include <chrono>
#include <random>
#include <sstream>
#include <iomanip>

namespace watzdb {

inline std::string GenerateUuid() {
    static std::random_device rd;
    static std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(0, 15);
    std::uniform_int_distribution<> dis2(8, 11);

    std::stringstream ss;
    ss << std::hex << std::setfill('0');
    for (int i = 0; i < 8; i++) ss << dis(gen);
    ss << "-";
    for (int i = 0; i < 4; i++) ss << dis(gen);
    ss << "-4"; // version 4
    for (int i = 0; i < 3; i++) ss << dis(gen);
    ss << "-";
    ss << dis2(gen); // variant
    for (int i = 0; i < 3; i++) ss << dis(gen);
    ss << "-";
    for (int i = 0; i < 12; i++) ss << dis(gen);
    return ss.str();
}

inline std::string ResolveToIp(const std::string& host_port) {
    std::string ep = host_port;
    if (ep.find("dns:///") == 0) ep = ep.substr(7);
    if (ep.find("ipv4:") == 0) ep = ep.substr(5);
    if (ep.find("ipv6:") == 0) ep = ep.substr(5);

    size_t colon = ep.find(':');
    std::string host = (colon == std::string::npos) ? ep : ep.substr(0, colon);
    std::string port = (colon == std::string::npos) ? "" : ep.substr(colon);

    if (host == "localhost" || host == "127.0.0.1") return "127.0.0.1" + port;

    struct addrinfo hints, *res = nullptr;
    std::memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET; // IPv4
    hints.ai_socktype = SOCK_STREAM;

    // Retry DNS resolution as kube-dns might be slow to propagate new pod names.
    // Total wait time up to ~10 seconds.
    int retries = 20;
    int sleep_ms = 500;
    int s = -1;
    for (int i = 0; i < retries; ++i) {
        s = getaddrinfo(host.c_str(), nullptr, &hints, &res);
        if (s == 0) break;
        
        if (i < retries - 1) {
            VLOG(1) << "Retrying DNS resolution for '" << host << "' (attempt " << (i + 1) << "/" << retries << "): " << gai_strerror(s);
            std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        }
    }

    if (s != 0) {
        LOG(ERROR) << "Failed to resolve hostname after " << retries << " attempts: '" << host << "' (error: " << gai_strerror(s) << ")";
        return host + port;
    }

    char ip_str[INET_ADDRSTRLEN];
    struct sockaddr_in* addr = (struct sockaddr_in*)res->ai_addr;
    if (inet_ntop(AF_INET, &addr->sin_addr, ip_str, sizeof(ip_str)) == nullptr) {
        VLOG(1) << "Failed to convert IP to string for host: " << host;
        freeaddrinfo(res);
        return host + port;
    }
    freeaddrinfo(res);

    return std::string(ip_str) + port;
}

inline std::string FormatMultiTarget(const std::vector<std::string>& endpoints) {
    if (endpoints.empty()) return "";
    
    std::string result = "ipv4:";
    for (size_t i = 0; i < endpoints.size(); ++i) {
        if (i > 0) result += ",";
        // Resolve each hostname to an IP address manually. This is the most 
        // robust way as requested by the user, as gRPC's ipv4 resolver 
        // accepts a comma-separated list of IP addresses.
        result += ResolveToIp(endpoints[i]);
    }
    return result;
}

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_NET_UTIL_H
