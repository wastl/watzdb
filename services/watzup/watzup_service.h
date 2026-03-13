#ifndef WATZDB_WATZUP_SERVICE_H
#define WATZDB_WATZUP_SERVICE_H

#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"
#include "services/common/net_util.h"
#include "config.pb.h"
#include <mutex>
#include <map>
#include <condition_variable>
#include <thread>
#include <cachemere/cache.h>
#include <cachemere/presets.h>
#include <prometheus/registry.h>
#include <prometheus/gauge.h>

#include "services/common/concurrency_limiter.h"
#include "services/common/sql/SqlEngine.h"
#include "services/watzup/sql_engine.h"
#include "services/watzup/watzup_raft_node.h"

namespace watzdb {

class WatzupProxyImpl final : public WatzupProxy::CallbackService {
public:
    /**
     * @brief Constructor for WatzupProxyImpl.
     * @param local_cluster_id ID of the cluster this proxy is primary for.
     * @param config Global configuration.
     */
    WatzupProxyImpl(int32_t local_cluster_id, const GlobalConfig& config);

    /**
     * @brief Destructor for WatzupProxyImpl.
     */
    ~WatzupProxyImpl() override;

    /**
     * @brief Set the registration heartbeat interval.
     * @param seconds Heartbeat interval in seconds.
     */
    void SetHeartbeatInterval(int32_t seconds) { heartbeat_interval_sec_ = seconds; }

    /** @brief Implementation of WatzupProxy::Put RPC. */
    grpc::ServerUnaryReactor* Put(grpc::CallbackServerContext* context, const PutRequest* request, PutResponse* response) override;
    /** @brief Implementation of WatzupProxy::Get RPC. */
    grpc::ServerUnaryReactor* Get(grpc::CallbackServerContext* context, const GetRequest* request, GetResponse* response) override;
    /** @brief Implementation of WatzupProxy::Delete RPC. */
    grpc::ServerUnaryReactor* Delete(grpc::CallbackServerContext* context, const DeleteRequest* request, DeleteResponse* response) override;
    /** @brief Implementation of WatzupProxy::DeleteRange RPC. */
    grpc::ServerUnaryReactor* DeleteRange(grpc::CallbackServerContext* context, const DeleteRangeRequest* request, DeleteRangeResponse* response) override;
    /** @brief Implementation of WatzupProxy::Scan RPC. */
    grpc::ServerWriteReactor<ScanResponse>* Scan(grpc::CallbackServerContext* context, const ScanRequest* request) override;
    /** @brief Implementation of WatzupProxy::WriteBatch RPC. */
    grpc::ServerReadReactor<WriteBatchRequest>* WriteBatch(grpc::CallbackServerContext* context, WriteBatchResponse* response) override;
    /** @brief Execute an SQL query. */
    grpc::ServerUnaryReactor* SqlQuery(grpc::CallbackServerContext* context, const SqlQueryRequest* request, SqlQueryResponse* response) override;

    // Synchronous versions for REST API
    void PutSync(const PutRequest* request, PutResponse* response);
    void GetSync(const GetRequest* request, GetResponse* response);
    void DeleteSync(const DeleteRequest* request, DeleteResponse* response);
    /** @brief Execute an SQL query synchronously (for REST and status UI). */
    SqlQueryResponse SqlQuerySync(const std::string& sql);
    /** @brief Access SQL engine statistics. */
    const sql::SqlStats& GetSqlStats() const;

    /**
     * @brief Helper for status UI: perform a scan and collect results in-memory (non-streaming).
     * @param start_key Start of the range (inclusive).
     * @param end_key End of the range (exclusive).
     * @param limit Maximum number of keys to return.
     * @param out_kvs Vector to store retrieved key-value pairs.
     * @param status_text Pointer to string to store error status text.
     * @return True if successful, false otherwise.
     */
    bool DebugScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                          std::vector<std::pair<std::string, std::string>>& out_kvs,
                          std::string* status_text);

    /**
     * @brief Similar to DebugScanCollect but returns Value objects.
     */
    bool ScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                     std::vector<std::pair<std::string, Value>>& out_kvs,
                     std::string* status_text, const std::string& column_family = "");

    /**
     * @brief Like ScanCollect but forwards the full ScanRequest (including condition/sql_ast) to the watzlet.
     */
    bool ScanCollectFull(const ScanRequest& req, int32_t limit,
                         std::vector<std::pair<std::string, Value>>& out_kvs,
                         std::string* status_text);
    /**
     * @brief Fan out a ScanRequest to ALL shard leaders (for SQL SELECT * across all shards).
     * Uses ListWatzlets on watzmann to discover all leaders, then merges results.
     * @param req The scan request to fan out.
     * @param limit Maximum total results (0 = unlimited).
     * @param out_kvs Output key-value pairs merged from all shards.
     * @param contributing_tasks Output list of watzlet addresses that contributed results.
     * @param status_text Optional status message output.
     * @return true if all shards responded successfully.
     */
    bool ScanCollectAllShards(const ScanRequest& req, int32_t limit,
                              std::vector<std::pair<std::string, Value>>& out_kvs,
                              std::vector<std::string>* contributing_tasks,
                              std::string* status_text);

    /**
     * @brief Manually trigger a registration report to Watzmann.
     */
    void TriggerReport();

    /** @brief Set the gRPC RPC port. */
    void SetRpcPort(int32_t port) { rpc_port_ = port; }

    /** @brief Set the Web status port. */
    void SetWebPort(int32_t port) { web_port_ = port; }
    /** @brief Set the Watzup ID. */
    void SetWatzupId(int32_t id) { watzup_id_ = id; }

    void SetWatzmannStub(int32_t cluster_id, std::unique_ptr<Watzmann::StubInterface> stub);
    void SetWatzletStub(int32_t cluster_id, const std::string& address, std::unique_ptr<Watzlet::StubInterface> stub);

    /** @brief Unregister from Watzmann during shutdown. */
    void UnregisterFromWatzmann();

    /** @brief Set the cache size in megabytes. */
    void SetCacheSizeMB(int64_t size_mb);

    /** @brief Set the Prometheus registry for metrics. */
    void SetRegistry(std::shared_ptr<prometheus::Registry> registry);

    /** @brief Set cache configuration. */
    void SetCacheConfig(const CacheConfig& config) { cache_config_ = config; }

    /** @brief Check if connected to control plane. */
    bool IsConnected() const;

    /** @brief Set max concurrency for load shedding. */
    void SetMaxConcurrency(int32_t max) {
        concurrency_limiter_ = std::make_unique<ConcurrencyLimiter>(max);
    }

    /** @brief Set the Watzup Raft node for distributed sequence locking. */
    void SetRaftNode(WatzupRaftNode* raft_node);

private:
    struct ClusterStubs {
        struct TimedWatzletStub {
            std::unique_ptr<Watzlet::StubInterface> stub;
            std::shared_ptr<grpc::Channel> channel;
            std::chrono::steady_clock::time_point last_used;
        };
        struct TimedWatzmannStub {
            std::unique_ptr<Watzmann::StubInterface> stub;
            std::shared_ptr<grpc::Channel> channel;
            std::chrono::steady_clock::time_point last_used;
        };
        TimedWatzmannStub watzmann;
        std::string watzmann_target;
        std::vector<std::string> watzmann_endpoints;
        // Map from address to timed stub
        std::map<std::string, TimedWatzletStub> watzlet_stubs;
        std::mutex mutex;
    };

    // Idle duration before recreating a channel
    static constexpr std::chrono::seconds kChannelIdleTimeout{60};

    Watzmann::StubInterface* GetWatzmannStub(int32_t cluster_id);
    void CreateWatzmannStub(int32_t cluster_id);
    Watzlet::StubInterface* GetWatzletStub(const std::string& address, ClusterStubs& stubs);

    LookupResponse LookupKey(const std::string& key, int32_t cluster_id, const std::string& column_family = "");
    void PopulateTrace(RequestTrace* trace);

    std::string HostForAdvertise();

    void ReportToWatzmann();

    int32_t local_cluster_id_;
    int32_t rpc_port_ = 0;
    int32_t web_port_ = 0;
    int32_t watzup_id_ = 0;
    GlobalConfig config_;
    std::map<int32_t, std::unique_ptr<ClusterStubs>> clusters_;

    // Leader cache: map of <cluster_id, shard_id> -> leader_address
    std::map<std::pair<int32_t, int32_t>, std::string> leader_cache_;
    std::mutex leader_cache_mutex_;

    std::atomic<bool> stop_reporting_{false};
    std::atomic<bool> report_immediately_{false};
    std::condition_variable report_cv_;
    std::mutex report_mutex_;
    std::thread reporting_thread_;
    int32_t heartbeat_interval_sec_ = 5;
    std::string task_uuid_;

    struct GetResponseCacheCustomCost {
        size_t operator()(const GetResponse& response) const {
            return response.ByteSizeLong();
        }
    };
    using ProxyCache = cachemere::presets::memory::TinyLFUCache<std::string, GetResponse, GetResponseCacheCustomCost>;
    std::unique_ptr<ProxyCache> proxy_cache_;

    std::shared_ptr<prometheus::Registry> registry_;
    prometheus::Gauge* cache_hit_rate_gauge_ = nullptr;
    prometheus::Gauge* cache_byte_hit_rate_gauge_ = nullptr;
    prometheus::Gauge* cache_items_gauge_ = nullptr;
    CacheConfig cache_config_;
    std::chrono::steady_clock::time_point last_cache_stats_log_;

    std::unique_ptr<ConcurrencyLimiter> concurrency_limiter_;

    // SQL engine (persistent so stats accumulate across requests)
    std::unique_ptr<WatzupStorageBackend> sql_backend_;
    std::unique_ptr<sql::SqlEngine> sql_engine_;
    std::mutex sql_engine_mutex_;

    WatzupRaftNode* raft_node_ = nullptr;
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVICE_H
