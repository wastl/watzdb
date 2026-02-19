#ifndef WATZDB_WATZMANN_SERVICE_H
#define WATZDB_WATZMANN_SERVICE_H

#include <memory>
#include <string>
#include <map>
#include <mutex>
#include <grpcpp/grpcpp.h>
#include "watzmann.grpc.pb.h"
#include "watzmann.pb.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <libnuraft/nuraft.hxx>
#include <atomic>
#include <future>
#include "services/common/raft/raft_node.h"

namespace watzdb {

struct WatzletInfo {
    int32_t shard_id; // shard id
    int32_t watzlet_id; // index within shard
    std::string grpc_address;
    std::string web_address;
    int64_t num_keys;
    int64_t data_size;
    bool is_leader;
    std::string role; // "REPLICA" or "WITNESS"
    std::chrono::system_clock::time_point last_seen;
};

struct WatzupInfo {
    int32_t id;
    std::string grpc_address;
    std::string web_address;
    std::chrono::system_clock::time_point last_seen;
};

class WatzmannServiceImpl final : public Watzmann::Service {
public:
    WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards);

    void SetRaftNode(raft::RaftNode* raft_node) { raft_node_ = raft_node; }

    grpc::Status RegisterWatzlet(grpc::ServerContext* context, const RegisterWatzletRequest* request, RegisterWatzletResponse* response) override;
    grpc::Status RegisterWatzup(grpc::ServerContext* context, const RegisterWatzupRequest* request, RegisterWatzupResponse* response) override;
    grpc::Status Lookup(grpc::ServerContext* context, const LookupRequest* request, LookupResponse* response) override;
    grpc::Status JoinCluster(grpc::ServerContext* context, const WatzmannJoinClusterRequest* request, WatzmannJoinClusterResponse* response) override;

    std::map<std::string, WatzletInfo> GetWatzlets();
    std::map<std::string, WatzupInfo> GetWatzups();

    // RAFT callback
    void ApplyRegister(const RegisterWatzletRequest& request);
    void ApplyRegisterWatzup(const RegisterWatzupRequest& request);

    bool IsLeader();

    // Snapshot helpers
    std::string ExportSnapshot();
    void ImportSnapshot(const std::string& data);

private:
    void RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const std::string& req_text = "", const std::string& res_text = "");

    int32_t prefix_len_;
    int32_t num_shards_;
    std::mutex mutex_;
    std::map<std::string, WatzletInfo> watzlets_;
    std::map<std::string, WatzupInfo> watzups_;
    std::map<int32_t, std::string> leaders_;
    raft::RaftNode* raft_node_ = nullptr;
};

} // namespace watzdb

#endif
