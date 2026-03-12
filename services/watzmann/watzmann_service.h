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
    int32_t watzlet_index; // index within shard
    std::string grpc_address;
    std::string web_address;
    int64_t num_keys;
    int64_t data_size;
    bool is_leader;
    std::string role; // "REPLICA" or "WITNESS"
    std::string uuid;
    std::string build_version; ///< Build version hash of the registered Watzlet.
    std::chrono::system_clock::time_point last_seen;
};

struct WatzupInfo {
    int32_t id;
    std::string grpc_address;
    std::string web_address;
    std::string uuid;
    std::string build_version; ///< Build version hash of the registered Watzup.
    std::chrono::system_clock::time_point last_seen;
};

/**
 * @brief Control plane service for managing WatzDB clusters.
 * 
 * This service implements the Watzmann control plane, providing registration
 * for Watzlets and Watzups, and key lookup for clients. It supports the
 * gRPC Callback API for non-blocking asynchronous request processing.
 */
class WatzmannServiceImpl final : public Watzmann::CallbackService {
public:
    /**
     * @brief Constructor for WatzmannServiceImpl.
     * @param prefix_len Length of the key prefix used for sharding.
     * @param num_shards Total number of shards in the cluster.
     */
    WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards);

    /**
     * @brief Destructor for WatzmannServiceImpl.
     */
    ~WatzmannServiceImpl() override;

    /**
     * @brief Set the RAFT node associated with this service.
     * @param raft_node Pointer to the RAFT node.
     */
    void SetRaftNode(raft::RaftNode* raft_node) { raft_node_ = raft_node; }

    /** @brief Implementation of Watzmann::RegisterWatzlet RPC. */
    grpc::ServerUnaryReactor* RegisterWatzlet(grpc::CallbackServerContext* context, const RegisterWatzletRequest* request, RegisterWatzletResponse* response) override;
    /** @brief Implementation of Watzmann::UnregisterWatzlet RPC. */
    grpc::ServerUnaryReactor* UnregisterWatzlet(grpc::CallbackServerContext* context, const UnregisterWatzletRequest* request, UnregisterWatzletResponse* response) override;
    /** @brief Implementation of Watzmann::RegisterWatzup RPC. */
    grpc::ServerUnaryReactor* RegisterWatzup(grpc::CallbackServerContext* context, const RegisterWatzupRequest* request, RegisterWatzupResponse* response) override;
    /** @brief Implementation of Watzmann::UnregisterWatzup RPC. */
    grpc::ServerUnaryReactor* UnregisterWatzup(grpc::CallbackServerContext* context, const UnregisterWatzupRequest* request, UnregisterWatzupResponse* response) override;
    /** @brief Implementation of Watzmann::Lookup RPC. */
    grpc::ServerUnaryReactor* Lookup(grpc::CallbackServerContext* context, const LookupRequest* request, LookupResponse* response) override;
    /** @brief Implementation of Watzmann::LookupBatch RPC. */
    grpc::ServerUnaryReactor* LookupBatch(grpc::CallbackServerContext* context, const LookupBatchRequest* request, LookupBatchResponse* response) override;
    /** @brief Implementation of Watzmann::ListWatzlets RPC. */
    grpc::ServerUnaryReactor* ListWatzlets(grpc::CallbackServerContext* context, const ListWatzletsRequest* request, ListWatzletsResponse* response) override;
    /** @brief Implementation of Watzmann::JoinCluster RPC. */
    grpc::ServerUnaryReactor* JoinCluster(grpc::CallbackServerContext* context, const WatzmannJoinClusterRequest* request, WatzmannJoinClusterResponse* response) override;

    /** @brief Get the current map of registered Watzlets. */
    std::map<std::string, WatzletInfo> GetWatzlets();
    /** @brief Get the current map of registered Watzups. */
    std::map<std::string, WatzupInfo> GetWatzups();

    /** @brief Periodically clean up stale registrations. */
    void CleanupStaleRegistrations();

    /**
     * @brief Apply a Watzlet registration (callback from RAFT).
     * @param request The registration request to apply.
     */
    void ApplyRegister(const RegisterWatzletRequest& request);

    /**
     * @brief Apply a Watzlet unregistration (callback from RAFT).
     * @param request The unregistration request to apply.
     */
    void ApplyUnregister(const UnregisterWatzletRequest& request);

    /**
     * @brief Apply a Watzup registration (callback from RAFT).
     * @param request The registration request to apply.
     */
    void ApplyRegisterWatzup(const RegisterWatzupRequest& request);

    /**
     * @brief Apply a Watzup unregistration (callback from RAFT).
     * @param request The unregistration request to apply.
     */
    void ApplyUnregisterWatzup(const UnregisterWatzupRequest& request);

    /** @brief Check if this node is currently the leader of the Watzmann cluster. */
    bool IsLeader();

    /** @brief Export a snapshot of the current service state. */
    std::string ExportSnapshot();
    /** @brief Import a snapshot to restore service state. */
    void ImportSnapshot(const std::string& data);

    /** @brief Set whether this node is leader (for testing). */
    void SetLeaderForTests(bool is_leader) { is_leader_for_tests_ = is_leader; }

private:
    void RecordMetrics(const std::string& method, const std::string& status, double latency_ms);

    int32_t prefix_len_;
    int32_t num_shards_;
    std::mutex mutex_;
    std::map<std::string, WatzletInfo> watzlets_;
    std::map<std::string, WatzupInfo> watzups_;
    std::map<int32_t, std::string> leaders_;
    raft::RaftNode* raft_node_ = nullptr;
    std::thread cleanup_thread_;
    std::condition_variable cleanup_cv_;
    std::mutex cleanup_mutex_;
    std::atomic<bool> stop_cleanup_{false};

    bool is_leader_for_tests_ = false;

    std::mutex join_mutex_;
    std::atomic<bool> join_in_progress_{false};
};

} // namespace watzdb

#endif
