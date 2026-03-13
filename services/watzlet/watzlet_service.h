#ifndef WATZDB_WATZLET_SERVICE_H
#define WATZDB_WATZLET_SERVICE_H

#include <memory>
#include <string>
#include <vector>
#include <grpcpp/grpcpp.h>
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <prometheus/summary.h>
#include <prometheus/gauge.h>
#include "watzlet.grpc.pb.h"
#include "watzmann.grpc.pb.h"
#include "sql.pb.h"
#include "raft.pb.h"
#include "config.pb.h"
#include <future>
#include <cachemere/cache.h>
#include <cachemere/presets.h>
#include "services/common/raft/raft_node.h"
#include "services/watzlet/sql_engine.h"
#include "services/common/concurrency_limiter.h"
#include "rocksdb/db.h"
#include <unordered_map>

namespace watzdb {
namespace raft {
    class RaftNode;
}

class WatzletServiceImpl final : public Watzlet::CallbackService {
public:
    /**
     * @brief Constructor for WatzletServiceImpl.
     * @param db Unique pointer to the RocksDB instance.
     * @param shard_id ID of the shard this Watzlet belongs to.
     * @param prefix_len Length of the key prefix used for sharding.
     * @param num_shards Total number of shards in the cluster.
     * @param watzmann_endpoints List of Watzmann control plane endpoints.
     * @param cluster_id ID of the cluster this Watzlet belongs to.
     * @param role Role of the Watzlet (REPLICA or WITNESS).
     * @param watzlet_index Index of the Watzlet within its shard.
     */
    WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, const std::vector<std::string>& watzmann_endpoints, int32_t cluster_id, WatzletConfig::Role role = WatzletConfig::REPLICA, int32_t watzlet_index = 0);

    /**
     * @brief Constructor for WatzletServiceImpl with an injected Watzmann stub (primarily for testing).
     * @param db Unique pointer to the RocksDB instance.
     * @param shard_id ID of the shard this Watzlet belongs to.
     * @param prefix_len Length of the key prefix used for sharding.
     * @param num_shards Total number of shards in the cluster.
     * @param watzmann_stub Injected Watzmann stub interface.
     * @param cluster_id ID of the cluster this Watzlet belongs to.
     * @param role Role of the Watzlet (REPLICA or WITNESS).
     * @param watzlet_index Index of the Watzlet within its shard.
     */
    WatzletServiceImpl(std::unique_ptr<rocksdb::DB> db, int32_t shard_id, int32_t prefix_len, int32_t num_shards, std::unique_ptr<Watzmann::StubInterface> watzmann_stub, int32_t cluster_id, WatzletConfig::Role role = WatzletConfig::REPLICA, int32_t watzlet_index = 0);

    /**
     * @brief Destructor for WatzletServiceImpl.
     */
    ~WatzletServiceImpl();

    /**
     * @brief Force the leader status for testing purposes.
     * @param is_leader Boolean indicating whether to force leader status.
     */
    void SetLeaderForTests(bool is_leader) { force_leader_for_tests_.store(is_leader); }

    /**
     * @brief Record metrics for an RPC call.
     * @param method Name of the RPC method.
     * @param status Status string (e.g., "OK" or "Error").
     * @param latency_ms Latency of the RPC call in milliseconds.
     * @param req_text Optional text representation of the request.
     * @param res_text Optional text representation of the response.
     * @param column_family Optional column family name.
     */
    void RecordMetrics(const std::string& method, const std::string& status, double latency_ms, const std::string& req_text = "", const std::string& res_text = "", const std::string& column_family = "");

    /**
     * @brief Check if a key belongs to this Watzlet's shard.
     * @param key The key to check.
     * @param column_family The column family name (optional).
     * @return True if the key belongs to this shard, false otherwise.
     */
    bool IsCorrectShard(const std::string& key, const std::string& column_family = "");
    bool IsCorrectShard(const std::string& key);

    /**
     * @brief Check if this Watzlet is currently the leader of its shard.
     * @return True if the Watzlet is the leader, false otherwise.
     */
    bool IsLeader();

    /**
     * @brief Set the hostname of this Watzlet.
     * @param hostname The hostname.
     */
    void SetHostname(const std::string& hostname) { hostname_ = hostname; }

    /**
     * @brief Manually trigger a registration report to Watzmann.
     */
    void TriggerReport();

    /**
     * @brief Set the interval for registration heartbeats to Watzmann.
     * @param seconds Heartbeat interval in seconds.
     */
    void SetHeartbeatInterval(int32_t seconds) { heartbeat_interval_sec_ = seconds; }

    /** @brief Implementation of Watzlet::Put RPC. */
    grpc::ServerUnaryReactor* Put(grpc::CallbackServerContext* context, const PutRequest* request, PutResponse* response) override;
    /** @brief Implementation of Watzlet::Get RPC. */
    grpc::ServerUnaryReactor* Get(grpc::CallbackServerContext* context, const GetRequest* request, GetResponse* response) override;
    /** @brief Implementation of Watzlet::Delete RPC. */
    grpc::ServerUnaryReactor* Delete(grpc::CallbackServerContext* context, const DeleteRequest* request, DeleteResponse* response) override;
    /** @brief Implementation of Watzlet::DeleteRange RPC. */
    grpc::ServerUnaryReactor* DeleteRange(grpc::CallbackServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) override;
    /** @brief Implementation of Watzlet::Scan RPC. */
    grpc::ServerWriteReactor<ScanResponse>* Scan(grpc::CallbackServerContext* context, const ScanRequest* request) override;
    /** @brief Implementation of Watzlet::WriteBatch RPC. */
    grpc::ServerReadReactor<WriteBatchRequest>* WriteBatch(grpc::CallbackServerContext* context, WriteBatchResponse* response) override;
    /** @brief Implementation of Watzlet::JoinCluster RPC. */
    grpc::ServerUnaryReactor* JoinCluster(grpc::CallbackServerContext* context, const JoinClusterRequest* request, JoinClusterResponse* response) override;

    /** @brief Set the Web status port. */
    void SetWebPort(int32_t port) { web_port_ = port; }
    /** @brief Set the gRPC RPC port. */
    void SetRpcPort(int32_t port) { rpc_port_ = port; }
    /** @brief Set the public address of the Watzlet. */
    void SetPublicAddr(const std::string& addr) { public_addr_ = addr; }
    /** @brief Set the RAFT node associated with this Watzlet. */
    void SetRaftNode(raft::RaftNode* raft_node);
    /** @brief Get the underlying RocksDB instance. */
    rocksdb::DB* GetDb() { return db_.get(); }
    /** @brief Pre-populate column family handles opened at DB startup (avoids re-creating existing CFs). */
    void SetColumnFamilyHandles(std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*> handles);
    /** @brief Set the role of this Watzlet. */
    void SetRole(WatzletConfig::Role role) { role_ = role; }
    /** @brief Set the Watzmann control plane endpoints. */
    void SetWatzmannEndpoints(const std::vector<std::string>& endpoints);

    /** @brief (Re-)creates the Watzmann stub by resolving endpoints. */
    void CreateWatzmannStub();

    /** @brief Unregister from Watzmann during shutdown. */
    void UnregisterFromWatzmann();

    /** @brief Get the shard ID. */
    int32_t GetShardId() const { return shard_id_; }
    /** @brief Get the Watzlet role. */
    WatzletConfig::Role GetRole() const { return role_; }
    /** @brief Get the Watzlet index within its shard. */
    int32_t GetWatzletIndex() const { return watzlet_index_; }
    /** @brief Get the path to the RocksDB database. */
    std::string GetDbPath() const;

    /** @brief Get or create a column family handle. */
    rocksdb::ColumnFamilyHandle* GetOrCreateColumnFamily(const std::string& cf_name);

    /** @brief Set the row cache size in megabytes. */
    void SetRowCacheSizeMB(int64_t size_mb);

    /** @brief Set cache configuration. */
    void SetCacheConfig(const CacheConfig& config) { cache_config_ = config; }

    /** @brief Set max concurrency for load shedding. */
    void SetMaxConcurrency(int32_t max) {
        concurrency_limiter_ = std::make_unique<ConcurrencyLimiter>(max);
    }

    /** @brief Set the Prometheus registry for metrics. */
    void SetRegistry(std::shared_ptr<prometheus::Registry> registry);

    void AddActiveReactor(void* reactor);
    void RemoveActiveReactor(void* reactor);
    void WaitForActiveReactors();

private:
    void PopulateTrace(RequestTrace* trace);
    grpc::Status PutInternal(grpc::ServerContext* context, const PutRequest* request, PutResponse* response);

    void ReportToWatzmann();
    void SetClusterId(int32_t cluster_id) { cluster_id_ = cluster_id; }

    /** @brief Get the Watzmann stub for the local cluster. */
    Watzmann::StubInterface* GetWatzmannStub();

    std::unique_ptr<ConcurrencyLimiter> concurrency_limiter_;

    mutable std::mutex watzmann_mutex_;
    std::unique_ptr<rocksdb::DB> db_;
    std::mutex cf_mutex_;
    std::unordered_map<std::string, std::unique_ptr<rocksdb::ColumnFamilyHandle>> cf_handles_;
    int32_t shard_id_;
    int32_t watzlet_index_ = 0;
    int32_t cluster_id_;
    int32_t rpc_port_ = 0;
    int32_t web_port_ = 0;
    std::string public_addr_;
    std::string hostname_;
    int32_t prefix_len_;
    int32_t num_shards_;
    std::atomic<bool> force_leader_for_tests_{false};
    prometheus::Family<prometheus::Counter>* rpc_counter_;
    prometheus::Family<prometheus::Summary>* rpc_latency_;
    prometheus::Family<prometheus::Counter>* rpc_error_counter_;
    
    std::unique_ptr<Watzmann::StubInterface> watzmann_stub_;
    std::atomic<bool> stop_reporting_{false};
    WatzletConfig::Role role_{WatzletConfig::REPLICA};
    std::vector<std::string> watzmann_endpoints_;
    std::atomic<bool> report_immediately_{false};
    std::condition_variable report_cv_;
    std::mutex report_mutex_;
    std::thread reporting_thread_;
    int32_t heartbeat_interval_sec_ = 30;
    bool last_leader_state_{false};
    std::string watzmann_target_;
    raft::RaftNode* raft_node_ = nullptr;
    std::string task_uuid_;

    struct ValueCacheCustomCost {
        size_t operator()(const Value& val) const {
            return val.ByteSizeLong();
        }
    };
    using RowCache = cachemere::presets::memory::TinyLFUCache<std::string, Value, ValueCacheCustomCost>;
    std::unique_ptr<RowCache> row_cache_;

    std::shared_ptr<prometheus::Registry> registry_;
    prometheus::Gauge* cache_hit_rate_gauge_ = nullptr;
    prometheus::Gauge* cache_byte_hit_rate_gauge_ = nullptr;
    prometheus::Gauge* cache_items_gauge_ = nullptr;
    CacheConfig cache_config_;
    std::chrono::steady_clock::time_point last_cache_stats_log_;
    std::map<void*, bool> active_reactors_;
    std::mutex reactor_mutex_;
    std::condition_variable reactor_cv_;
};

} // namespace watzdb

#endif
