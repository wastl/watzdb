#ifndef WATZDB_WATZLET_SERVICE_H
#define WATZDB_WATZLET_SERVICE_H

#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include "watzlet.grpc.pb.h"
#include "watzmann.grpc.pb.h"
#include "raft.pb.h"
#include "rocksdb/db.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <prometheus/summary.h>
#include <libnuraft/nuraft.hxx>
#include <atomic>
#include <future>
#include "services/common/raft/raft_node.h"

namespace watzdb {

class WatzletServiceImpl final : public Watzlet::Service {
public:
    WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, const std::vector<std::string>& watzmann_endpoints, int32_t cluster_id, WatzletConfig::Role role = WatzletConfig::REPLICA, int32_t watzlet_index = 0);
    WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::unique_ptr<Watzmann::StubInterface> watzmann_stub, int32_t cluster_id, WatzletConfig::Role role = WatzletConfig::REPLICA, int32_t watzlet_index = 0);
    ~WatzletServiceImpl();

    // Test-only helper to bypass RAFT leader requirement in unit/integration tests
    void SetLeaderForTests(bool is_leader) { force_leader_for_tests_.store(is_leader); }

    void RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const std::string& req_text = "", const std::string& res_text = "");
    bool IsCorrectShard(const std::string& key);
    bool IsLeader();
    void TriggerReport();
    void SetHeartbeatInterval(int32_t seconds) { heartbeat_interval_sec_ = seconds; }

    grpc::Status Put(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) override;
    grpc::Status Get(grpc::ServerContext* context, const GetRequest* request, GetResponse* response) override;
    grpc::Status Delete(grpc::ServerContext* context, const DeleteRequest* request, DeleteResponse* response) override;
    grpc::Status DeleteRange(grpc::ServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) override;
    grpc::Status Scan(grpc::ServerContext* context, const ScanRequest* request, grpc::ServerWriter<ScanResponse>* writer) override;
    grpc::Status WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WriteBatchRequest>* reader, WriteBatchResponse* response) override;
    grpc::Status JoinCluster(grpc::ServerContext* context, const JoinClusterRequest* request, JoinClusterResponse* response) override;

    void SetWebPort(int32_t port) { web_port_ = port; }
    void SetRpcPort(int32_t port) { rpc_port_ = port; }
    void SetPublicAddr(const std::string& addr) { public_addr_ = addr; }
    void SetRaftNode(raft::RaftNode* raft_node) { raft_node_ = raft_node; }
    rocksdb::DB* GetDb() { return db_.get(); }
    void SetRole(WatzletConfig::Role role) { role_ = role; }
    void SetWatzmannEndpoints(const std::vector<std::string>& endpoints);

private:
    grpc::Status PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response);

    void ReportToWatzmann();
    void SetClusterId(int32_t cluster_id) { cluster_id_ = cluster_id; }

    std::unique_ptr<rocksdb::DB> db_;
    int32_t shard_id_;
    int32_t watzlet_index_ = 0;
    int32_t cluster_id_;
    int32_t rpc_port_ = 0;
    int32_t web_port_ = 0;
    std::string public_addr_;
    int32_t prefix_len_;
    int32_t num_shards_;
    std::atomic<bool> force_leader_for_tests_{false};
    prometheus::Family<prometheus::Counter>* rpc_counter_;
    prometheus::Family<prometheus::Summary>* rpc_latency_;
    prometheus::Family<prometheus::Counter>* rpc_error_counter_;
    
    std::unique_ptr<Watzmann::StubInterface> watzmann_stub_;
    std::atomic<bool> stop_reporting_{false};
    WatzletConfig::Role role_{WatzletConfig::REPLICA};
    std::atomic<bool> report_immediately_{false};
    std::condition_variable report_cv_;
    std::mutex report_mutex_;
    std::thread reporting_thread_;
    int32_t heartbeat_interval_sec_ = 30;
    bool last_leader_state_{false};
    raft::RaftNode* raft_node_ = nullptr;
};

} // namespace watzdb

#endif
