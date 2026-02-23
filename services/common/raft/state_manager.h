#ifndef WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H
#define WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H

#include <libnuraft/nuraft.hxx>
#include <string>
#include <mutex>

namespace watzdb::raft {
    /**
     * @brief NuRaft state manager implementation.
     *
     * Responsible for loading/saving cluster configuration, server state,
     * and managing the log store.
     */
    class StateManager : public nuraft::state_mgr {
    public:
        /**
         * @brief Construct a new StateManager.
         * @param srv_id ID of this server.
         * @param endpoint Endpoint of this server.
         * @param seed_endpoint Optional endpoint of a seed server to join cluster.
         * @param log_path Path for disk-based log storage (empty for in-memory).
         */
        StateManager(int srv_id, const std::string& endpoint, const std::string& seed_endpoint = "",
                     const std::string& log_path = "");

        /** @brief Load the log store. */
        nuraft::ptr<nuraft::log_store> load_log_store() override;

        /** @brief Load the cluster configuration. */
        nuraft::ptr<nuraft::cluster_config> load_config() override;

        /** @brief Save the cluster configuration. */
        void save_config(const nuraft::cluster_config& config) override;

        /** @brief Save the server state (term, vote, etc.). */
        void save_state(const nuraft::srv_state& state) override;

        /** @brief Read the server state. */
        nuraft::ptr<nuraft::srv_state> read_state() override;

        /** @brief Get this server's ID. */
        nuraft::int32 server_id() override;

        /** @brief Handle system exit. */
        void system_exit(const int exit_code) override;

    private:
        void load_state_from_disk();
        nuraft::int32 srv_id_;
        std::string endpoint_;
        std::string seed_endpoint_;
        std::string log_path_;
        nuraft::ptr<nuraft::cluster_config> my_config_;
        nuraft::ptr<nuraft::srv_state> my_state_;
        nuraft::ptr<nuraft::log_store> log_store_;
        mutable std::mutex config_lock_;
    };
} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_STATE_MANAGER_H
