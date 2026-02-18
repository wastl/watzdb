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

class WatzupProxyImpl final : public WatzupProxy::Service {
public:
    WatzupProxyImpl(int32_t local_cluster_id, const GlobalConfig& config);
    ~WatzupProxyImpl() override;

    void SetHeartbeatInterval(int32_t seconds) { heartbeat_interval_sec_ = seconds; }

    grpc::Status Put(grpc::ServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) override;
    grpc::Status Get(grpc::ServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) override;
    grpc::Status Delete(grpc::ServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) override;
    grpc::Status DeleteRange(grpc::ServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) override;
    grpc::Status Scan(grpc::ServerContext* context, const WatzupScanRequest* request, grpc::ServerWriter<WatzupScanResponse>* writer) override;
    grpc::Status WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WatzupWriteBatchRequest>* reader, WatzupWriteBatchResponse* response) override;

    // Helper for status UI: perform a scan and collect results in-memory (non-streaming)
    bool DebugScanCollect(const std::string& start_key, const std::string& end_key, int32_t limit,
                          std::vector<std::pair<std::string, std::string>>& out_kvs,
                          std::string* status_text);

    void TriggerReport();
    void SetRpcPort(int32_t port) { rpc_port_ = port; }
    
    struct LastOpDebug {
        int32_t cluster_id;
        std::string watzlet_address;
        bool forwarded;
        double latency_ms;
    };
    LastOpDebug GetLastOpDebug();

    void SetWebPort(int32_t port) { web_port_ = port; }
    void SetPromPort(int32_t port) { prom_port_ = port; }
    void SetWatzupId(int32_t id) { watzup_id_ = id; }

    // Inject stubs for testing
    void SetWatzmannStub(int32_t cluster_id, std::unique_ptr<Watzmann::StubInterface> stub) {
        if (clusters_.count(cluster_id)) {
            clusters_[cluster_id]->watzmann.stub = std::move(stub);
            clusters_[cluster_id]->watzmann.channel.reset();
            clusters_[cluster_id]->watzmann.last_used = std::chrono::steady_clock::now();
        }
    }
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
    int32_t prom_port_ = 0;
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
