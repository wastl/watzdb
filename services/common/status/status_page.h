#ifndef WATZDB_SERVICES_COMMON_STATUS_STATUS_PAGE_H
#define WATZDB_SERVICES_COMMON_STATUS_STATUS_PAGE_H

#include <string>
#include <vector>
#include <memory>
#include "services/watzmann/watzmann_service.h"
#include "config.pb.h"
#include "status_base.h"

namespace watzdb {

class SystemStatusModule : public StatusModule {
public:
    SystemStatusModule(const WatzmannConfig& config) : config_(config) {}
    SystemStatusModule(const WatzletConfig& config) {
        config_.set_server_id(config.server_id());
        config_.set_rpc_port(config.rpc_port());
        config_.set_web_port(config.web_port());
        config_.set_raft_endpoint(config.raft_endpoint());
    }
    std::string GetModuleName() const override { return "System Info"; }
    std::string GetModuleId() const override { return "system"; }
    std::string GetHtml() override;
private:
    WatzmannConfig config_;
};

class RaftStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override { return "RAFT Status"; }
    std::string GetModuleId() const override { return "raft"; }
    std::string GetHtml() override;
};

class ClusterStatusModule : public StatusModule {
public:
    ClusterStatusModule(WatzmannServiceImpl* service) : service_(service) {}
    std::string GetModuleName() const override { return "Cluster Status"; }
    std::string GetModuleId() const override { return "cluster"; }
    std::string GetHtml() override;
private:
    WatzmannServiceImpl* service_;
};

class RpcStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override { return "RPC Status"; }
    std::string GetModuleId() const override { return "rpc"; }
    std::string GetHtml() override;
};

class LogStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override { return "Log Status"; }
    std::string GetModuleId() const override { return "log"; }
    std::string GetHtml() override;
};

class StatusPage {
public:
    StatusPage(const std::string& title) : title_(title) {}
    void AddModule(std::shared_ptr<StatusModule> module) { modules_.push_back(module); }
    std::string Render();
private:
    std::string title_;
    std::vector<std::shared_ptr<StatusModule>> modules_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_STATUS_PAGE_H
