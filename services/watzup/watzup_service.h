#ifndef WATZDB_WATZUP_SERVICE_H
#define WATZDB_WATZUP_SERVICE_H

#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"
#include "config.pb.h"
#include <mutex>
#include <map>
#include <condition_variable>
#include <thread>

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
    grpc::ServerUnaryReactor* Put(grpc::CallbackServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) override;
    /** @brief Implementation of WatzupProxy::Get RPC. */
    grpc::ServerUnaryReactor* Get(grpc::CallbackServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) override;
    /** @brief Implementation of WatzupProxy::Delete RPC. */
    grpc::ServerUnaryReactor* Delete(grpc::CallbackServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) override;
    /** @brief Implementation of WatzupProxy::DeleteRange RPC. */
    grpc::ServerUnaryReactor* DeleteRange(grpc::CallbackServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) override;
    /** @brief Implementation of WatzupProxy::Scan RPC. */
    grpc::ServerWriteReactor<WatzupScanResponse>* Scan(grpc::CallbackServerContext* context, const WatzupScanRequest* request) override;
    /** @brief Implementation of WatzupProxy::WriteBatch RPC. */
    grpc::ServerReadReactor<WatzupWriteBatchRequest>* WriteBatch(grpc::CallbackServerContext* context, WatzupWriteBatchResponse* response) override;

    // Synchronous versions for REST API
    void PutSync(const WatzupPutRequest* request, WatzupPutResponse* response);
    void GetSync(const WatzupGetRequest* request, WatzupGetResponse* response);
    void DeleteSync(const WatzupDeleteRequest* request, WatzupDeleteResponse* response);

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
     * @brief Manually trigger a registration report to Watzmann.
     */
    void TriggerReport();

    /** @brief Set the gRPC RPC port. */
    void SetRpcPort(int32_t port) { rpc_port_ = port; }
    
    /** @brief Structure holding debug information about the last proxy operation. */
    struct LastOpDebug {
        int32_t cluster_id;
        std::string watzlet_address;
        bool forwarded;
        double latency_ms;
    };

    /** @brief Get the last operation debug information. */
    LastOpDebug GetLastOpDebug();

    /** @brief Set the Web status port. */
    void SetWebPort(int32_t port) { web_port_ = port; }
    /** @brief Set the Watzup ID. */
    void SetWatzupId(int32_t id) { watzup_id_ = id; }

    /**
     * @brief Inject a Watzmann stub for testing.
     * @param cluster_id ID of the cluster.
     * @param stub Unique pointer to the stub interface.
     */
    void SetWatzmannStub(int32_t cluster_id, std::unique_ptr<Watzmann::StubInterface> stub) {
        if (clusters_.count(cluster_id)) {
            clusters_[cluster_id]->watzmann.stub = std::move(stub);
            clusters_[cluster_id]->watzmann.channel.reset();
            clusters_[cluster_id]->watzmann.last_used = std::chrono::steady_clock::now();
        }
    }

    /**
     * @brief Inject a Watzlet stub for testing.
     * @param cluster_id ID of the cluster.
     * @param address Address of the Watzlet.
     * @param stub Unique pointer to the stub interface.
     */
    void SetWatzletStub(int32_t cluster_id, const std::string& address, std::unique_ptr<Watzlet::StubInterface> stub) {
        if (clusters_.count(cluster_id)) {
            std::lock_guard<std::mutex> lock(clusters_[cluster_id]->mutex);
            ClusterStubs::TimedWatzletStub t;
            t.stub = std::move(stub);
            t.channel.reset();
            t.last_used = std::chrono::steady_clock::now();
            clusters_[cluster_id]->watzlet_stubs[address] = std::move(t);
        }
    }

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
        // Map from address to timed stub
        std::map<std::string, TimedWatzletStub> watzlet_stubs;
        std::mutex mutex;
    };

    // Idle duration before recreating a channel
    static constexpr std::chrono::seconds kChannelIdleTimeout{60};

    Watzmann::StubInterface* GetWatzmannStub(int32_t cluster_id);
    Watzlet::StubInterface* GetWatzletStub(const std::string& address, ClusterStubs& stubs);

    LookupResponse LookupKey(const std::string& key, int32_t cluster_id);
    
    void ReportToWatzmann();

    int32_t local_cluster_id_;
    int32_t rpc_port_ = 0;
    int32_t web_port_ = 0;
    int32_t watzup_id_ = 0;
    GlobalConfig config_;
    std::map<int32_t, std::unique_ptr<ClusterStubs>> clusters_;

    struct DebugInfo {
        int32_t cluster_id;
        std::string watzlet_address;
        bool forwarded;
        double latency_ms;
    };
    std::mutex debug_mutex_;
    DebugInfo last_debug_info_;

    std::atomic<bool> stop_reporting_{false};
    std::atomic<bool> report_immediately_{false};
    std::condition_variable report_cv_;
    std::mutex report_mutex_;
    std::thread reporting_thread_;
    int32_t heartbeat_interval_sec_ = 5;
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVICE_H
