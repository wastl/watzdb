#include "services/common/config/config_utils.h"
#include "absl/strings/str_format.h"

namespace watzdb {
    absl::Status ConfigUtils::ValidateConfig(const GlobalConfig& config) {
        if (config.prefix_len() <= 0) {
            return absl::InvalidArgumentError("GlobalConfig::prefix_len must be positive");
        }
        if (config.clusters_size() == 0) {
            return absl::InvalidArgumentError("At least one cluster must be defined");
        }
        for (int i = 0; i < config.clusters_size(); ++i) {
            const auto& cluster = config.clusters(i);
            if (cluster.watzmann_size() == 0) {
                return absl::InvalidArgumentError(
                    absl::StrFormat("Cluster %d: at least one Watzmann server must be defined", i));
            }
            if (cluster.shards_size() == 0) {
                return absl::InvalidArgumentError(
                    absl::StrFormat("Cluster %d: at least one shard must be defined", i));
            }
            for (int s = 0; s < cluster.shards_size(); ++s) {
                const auto& shard = cluster.shards(s);
                if (shard.watzlet_size() == 0) {
                    return absl::InvalidArgumentError(
                        absl::StrFormat("Cluster %d Shard %d: at least one Watzlet must be defined", i, s));
                }
            }
        }
        return absl::OkStatus();
    }

    std::vector<std::string> ConfigUtils::GetWatzmannEndpoints(const ClusterConfig& cluster) {
        std::vector<std::string> endpoints;
        for (const auto& w_config : cluster.watzmann()) {
            std::string host = w_config.hostname().empty() ? "127.0.0.1" : w_config.hostname();
            endpoints.push_back(absl::StrFormat("%s:%d", host, w_config.rpc().port()));
        }
        return endpoints;
    }

    absl::StatusOr<ClusterConfig> ConfigUtils::GetClusterConfig(const GlobalConfig& config, int32_t cluster_index) {
        if (cluster_index < 0 || cluster_index >= config.clusters_size()) {
            return absl::NotFoundError(absl::StrFormat("ClusterConfig at index %d not found", cluster_index));
        }
        return config.clusters(cluster_index);
    }

    absl::StatusOr<WatzmannConfig> ConfigUtils::GetWatzmannConfig(const ClusterConfig& cluster, int32_t server_id) {
        if (server_id < 0 || server_id >= cluster.watzmann_size()) {
            return absl::NotFoundError(absl::StrFormat("WatzmannConfig at index %d not found", server_id));
        }
        return cluster.watzmann(server_id);
    }

    absl::StatusOr<WatzletConfig> ConfigUtils::GetWatzletConfig(const ClusterConfig& cluster, int32_t shard_id, int32_t watzlet_index) {
        if (shard_id < 0 || shard_id >= cluster.shards_size()) {
            return absl::NotFoundError(absl::StrFormat("ShardConfig at index %d not found", shard_id));
        }
        const auto& shard = cluster.shards(shard_id);
        if (watzlet_index < 0 || watzlet_index >= shard.watzlet_size()) {
            return absl::NotFoundError(absl::StrFormat("WatzletConfig at index %d not found in shard %d", watzlet_index, shard_id));
        }
        return shard.watzlet(watzlet_index);
    }

    absl::StatusOr<WatzupConfig> ConfigUtils::GetWatzupConfig(const ClusterConfig& cluster, int32_t index) {
        if (index < 0 || index >= cluster.watzup_size()) {
            return absl::NotFoundError(absl::StrFormat("WatzupConfig at index %d not found", index));
        }
        return cluster.watzup(index);
    }

    int32_t ConfigUtils::GetWatzmannNodeId(const ClusterConfig& cluster, int32_t task_index) {
        // 0-based index for NuRaft
        if (task_index < 0 || task_index >= cluster.watzmann_size())
            return -1;
        return task_index;
    }

    absl::StatusOr<NodeId> ConfigUtils::GetNodeId(const GlobalConfig& config,
                                                  const WatzmannConfig& watzmann_config) {
        for (int j = 0; j < config.clusters_size(); ++j) {
            auto cluster = config.clusters(j);
            for (int i = 0; i < cluster.watzmann_size(); ++i) {
                if (cluster.watzmann(i).SerializeAsString() == watzmann_config.SerializeAsString())
                    return NodeId{j, i};
            }
        }
        return absl::NotFoundError("WatzmannConfig not found in cluster");
    }

    int32_t ConfigUtils::GetWatzletNodeId(const GlobalConfig& config, int32_t cluster_index) {
        // 0-based index for NuRaft (cluster index)
        if (cluster_index < 0 || cluster_index >= config.clusters_size())
            return -1;
        return cluster_index;
    }

    absl::StatusOr<NodeId> ConfigUtils::GetNodeId(const GlobalConfig& config, const WatzletConfig& watzlet_config) {
        auto loc_res = GetWatzletLocation(config, watzlet_config);
        if (!loc_res.ok()) return loc_res.status();
        return NodeId{loc_res->cluster_index, loc_res->watzlet_index};
    }

    absl::StatusOr<ConfigUtils::WatzletLocation> ConfigUtils::GetWatzletLocation(const GlobalConfig& config, const WatzletConfig& watzlet_config) {
        for (int c = 0; c < config.clusters_size(); ++c) {
            const auto& cluster = config.clusters(c);
            for (int s = 0; s < cluster.shards_size(); ++s) {
                const auto& shard = cluster.shards(s);
                for (int w = 0; w < shard.watzlet_size(); ++w) {
                    const auto& candidate = shard.watzlet(w);
                    if (candidate.rpc().port() == watzlet_config.rpc().port() &&
                        candidate.raft().raft_endpoint() == watzlet_config.raft().raft_endpoint()) {
                        return WatzletLocation{c, s, w};
                    }
                }
            }
        }
        return absl::NotFoundError("WatzletConfig not found in any cluster");
    }

    std::string ConfigUtils::GetPublicGrpcAddress(const std::string& hostname, int32_t port) {
        return absl::StrFormat("%s:%d", hostname, port);
    }

    std::string ConfigUtils::GetPublicWebAddress(const std::string& hostname, int32_t port) {
        return absl::StrFormat("%s:%d", hostname, port);
    }

    std::string ConfigUtils::GetPublicPromAddress(const std::string& hostname, int32_t port) {
        return absl::StrFormat("%s:%d", hostname, port);
    }
} // namespace watzdb
