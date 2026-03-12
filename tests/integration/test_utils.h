#ifndef WATZDB_TEST_UTILS_H
#define WATZDB_TEST_UTILS_H

#include <memory>
#include <string>
#include <vector>
#include <filesystem>
#include <thread>
#include <grpcpp/grpcpp.h>
#include "config.pb.h"
#include "services/watzmann/watzmann_server.h"
#include "services/watzlet/watzlet_server.h"
#include "services/watzup/watzup_server.h"

namespace watzdb {

/**
 * @brief Helper class to manage an in-process WatzDB cluster for testing.
 */
class InProcessCluster {
public:
    struct ClusterOptions {
        int num_watzmann = 1;
        int num_shards = 1;
        int watzlets_per_shard = 1;
        int num_watzup = 1;
        int prefix_len = 3;
        std::string base_dir = "/tmp/watzdb_test";
        int base_port = 50000;
        bool use_raft = true;
    };

    explicit InProcessCluster(const ClusterOptions& options);
    ~InProcessCluster();

    void Start();
    void Stop();

    // Multi-cluster support
    void AddCluster(const ClusterOptions& options);
    const GlobalConfig& GetGlobalConfig() const { return global_config_; }
    const ClusterConfig& GetClusterConfig(int cluster_idx) const { return global_config_.clusters(cluster_idx); }

    // Helper to get an address for a component
    std::string GetWatzmannAddress(int cluster_idx, int index) const;
    std::string GetWatzupAddress(int cluster_idx, int index) const;
    std::string GetWatzletAddress(int cluster_idx, int shard_id, int index) const;

    // Direct access to servers if needed
    WatzmannServer* GetWatzmann(int cluster_idx, int index) { return clusters_[cluster_idx].watzmann_servers[index].get(); }
    WatzletServer* GetWatzlet(int cluster_idx, int shard_id, int index) { return clusters_[cluster_idx].watzlet_servers[shard_id][index].get(); }
    WatzupServer* GetWatzup(int cluster_idx, int index) { return clusters_[cluster_idx].watzup_servers[index].get(); }

private:
    struct InternalCluster {
        ClusterOptions options;
        std::vector<std::unique_ptr<WatzmannServer>> watzmann_servers;
        std::vector<std::vector<std::unique_ptr<WatzletServer>>> watzlet_servers;
        std::vector<std::unique_ptr<WatzupServer>> watzup_servers;
    };

    GlobalConfig global_config_;
    std::vector<InternalCluster> clusters_;
    int next_port_;
    
    std::vector<std::thread> server_threads_;
};

} // namespace watzdb

#endif // WATZDB_TEST_UTILS_H
