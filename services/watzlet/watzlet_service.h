#ifndef WATZDB_WATZLET_SERVICE_H
#define WATZDB_WATZLET_SERVICE_H

#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include "watzlet.grpc.pb.h"
#include "raft.pb.h"
#include "rocksdb/db.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <prometheus/summary.h>
#include <libnuraft/nuraft.hxx>
#include <atomic>

namespace watzdb {

class WatzletServiceImpl final : public Watzlet::Service {
public:
    WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, nuraft::ptr<nuraft::raft_server> raft, prometheus::Registry* reg, const std::string& watzmann_addr);
    ~WatzletServiceImpl();

    // Test-only helper to bypass RAFT leader requirement in unit/integration tests
    void SetLeaderForTests(bool is_leader) { force_leader_for_tests_.store(is_leader); }

    void RecordMetrics(const std::string& method, const std::string& status, double latency_s);
    bool IsCorrectShard(const std::string& key);
    bool IsLeader();
    void TriggerReport();

    grpc::Status Put(grpc::ServerContext* context, const PutRequest* request, PutResponse* response) override;
    grpc::Status Get(grpc::ServerContext* context, const GetRequest* request, GetResponse* response) override;
    grpc::Status Delete(grpc::ServerContext* context, const DeleteRequest* request, DeleteResponse* response) override;
    grpc::Status DeleteRange(grpc::ServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) override;
    grpc::Status Scan(grpc::ServerContext* context, const ScanRequest* request, grpc::ServerWriter<ScanResponse>* writer) override;
    grpc::Status WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WriteBatchRequest>* reader, WriteBatchResponse* response) override;
    grpc::Status JoinCluster(grpc::ServerContext* context, const JoinClusterRequest* request, JoinClusterResponse* response) override;

private:
    grpc::Status PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response);

    void ReportToWatzmann();

    std::unique_ptr<rocksdb::DB> db_;
    int32_t shard_id_;
    int32_t prefix_len_;
    int32_t num_shards_;
    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::atomic<bool> force_leader_for_tests_{false};
    prometheus::Family<prometheus::Counter>* rpc_counter_;
    prometheus::Family<prometheus::Summary>* rpc_latency_;
    prometheus::Family<prometheus::Counter>* rpc_error_counter_;
    
    std::string watzmann_addr_;
    std::atomic<bool> stop_reporting_{false};
    std::atomic<bool> report_immediately_{false};
    std::condition_variable report_cv_;
    std::mutex report_mutex_;
    std::thread reporting_thread_;
    bool last_leader_state_{false};
};

} // namespace watzdb

#endif
