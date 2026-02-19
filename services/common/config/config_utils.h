#ifndef WATZDB_SERVICES_COMMON_CONFIG_CONFIG_UTILS_H
#define WATZDB_SERVICES_COMMON_CONFIG_CONFIG_UTILS_H

#include <vector>
#include <string>
#include "config.pb.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace watzdb {

    struct NodeId {
        // Index of cluster in the global configuration. 0-based.
        int32_t cluster_index;

        // Index of task in the job. 0-based.
        int32_t task_index;
    };

/**
 * Utility class for working with WatzDB configuration.
 */
class ConfigUtils {
public:
    /**
     * Validates the global configuration for consistency.
     * @param config The global configuration to validate.
     * @return OK if valid, error status otherwise.
     */
    static absl::Status ValidateConfig(const GlobalConfig& config);

    /**
     * Returns the list of Watzmann endpoints from the cluster configuration.
     * @param cluster The cluster configuration.
     * @return Vector of endpoints (host:port).
     */
    static std::vector<std::string> GetWatzmannEndpoints(const ClusterConfig& cluster);

    /**
     * Finds the ClusterConfig for a specific cluster index.
     * @param config The global configuration.
     * @param cluster_index The index of the cluster.
     * @return The ClusterConfig if found, or an error status.
     */
    static absl::StatusOr<ClusterConfig> GetClusterConfig(const GlobalConfig& config, int32_t cluster_index);

    /**
     * Finds the WatzmannConfig for a specific server_id (index) within a cluster.
     * @param cluster The cluster configuration.
     * @param server_id The index of the server.
     * @return The WatzmannConfig if found, or an error status.
     */
    static absl::StatusOr<WatzmannConfig> GetWatzmannConfig(const ClusterConfig& cluster, int32_t server_id);

    /**
     * Finds the WatzletConfig for a specific shard_id and watzlet_index within a cluster.
     * @param cluster The cluster configuration.
     * @param shard_id The index of the shard.
     * @param watzlet_index The index of the watzlet within the shard.
     * @return The WatzletConfig if found, or an error status.
     */
    static absl::StatusOr<WatzletConfig> GetWatzletConfig(const ClusterConfig& cluster, int32_t shard_id, int32_t watzlet_index = 0);

    /**
     * Finds the WatzupConfig for a specific index within a cluster.
     * @param cluster The cluster configuration.
     * @param index The index of the watzup proxy.
     * @return The WatzupConfig if found, or an error status.
     */
    static absl::StatusOr<WatzupConfig> GetWatzupConfig(const ClusterConfig& cluster, int32_t index);

    /**
     * Gets the RAFT node ID for a Watzmann task.
     * @param cluster The cluster configuration.
     * @param task_index The index of the Watzmann task.
     * @return Node ID (0-based index).
     */
    static int32_t GetWatzmannNodeId(const ClusterConfig& cluster, int32_t task_index);

    static absl::StatusOr<NodeId> GetNodeId(const GlobalConfig& config, const WatzmannConfig& watzmann_config);

    /**
     * Gets the RAFT node ID for a Watzlet task.
     * @param config The global configuration.
     * @param cluster_index The index of the cluster.
     * @return Node ID (0-based index).
     */
    static int32_t GetWatzletNodeId(const GlobalConfig& config, int32_t cluster_index);

    static absl::StatusOr<NodeId> GetNodeId(const GlobalConfig& config, const WatzletConfig& watzlet_config);

    /**
     * Gets the shard ID and watzlet index for a WatzletConfig.
     */
    struct WatzletLocation {
        int32_t cluster_index;
        int32_t shard_id;
        int32_t watzlet_index;
    };
    static absl::StatusOr<WatzletLocation> GetWatzletLocation(const GlobalConfig& config, const WatzletConfig& watzlet_config);

    /**
     * Gets the public gRPC address for a node.
     * @param hostname The hostname of the node.
     * @param port The gRPC port.
     * @return Full address (host:port).
     */
    static std::string GetPublicGrpcAddress(const std::string& hostname, int32_t port);

    /**
     * Gets the public Web address for a node.
     * @param hostname The hostname of the node.
     * @param port The Web port.
     * @return Full address (host:port).
     */
    static std::string GetPublicWebAddress(const std::string& hostname, int32_t port);

    /**
     * Gets the public Prometheus address for a node.
     * @param hostname The hostname of the node.
     * @param port The Prometheus port.
     * @return Full address (host:port).
     */
    static std::string GetPublicPromAddress(const std::string& hostname, int32_t port);
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_CONFIG_CONFIG_UTILS_H
