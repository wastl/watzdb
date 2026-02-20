#ifndef WATZDB_WATZLET_SERVER_H
#define WATZDB_WATZLET_SERVER_H

#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include <prometheus/registry.h>
#include "absl/status/status.h"
#include <thread>
#include "config.pb.h"
#include "watzlet_service.h"
#include "services/common/http/http_server.h"
#include "services/common/raft/raft_node.h"
#include "rocksdb/db.h"

namespace watzdb {

class WatzletRaftNode : public raft::RaftNode {
public:
    WatzletRaftNode(const raft::RaftConfig& config, rocksdb::DB* db)
        : raft::RaftNode(config), db_(db) {}

    absl::Status ApplyEntry(const RaftLogEntry& entry) override {
        // Witness nodes should not apply data mutations to RocksDB, but still keep RAFT logs.
        if (config_.is_witness) return absl::OkStatus();
        if (!db_) return absl::FailedPreconditionError("DB not set");

        rocksdb::WriteOptions wo;
        rocksdb::Status s;
        switch (entry.type()) {
            case RaftLogEntry::PUT: {
                std::string serialized_value;
                entry.put().value().SerializeToString(&serialized_value);
                s = db_->Put(wo, entry.put().key(), serialized_value);
                break;
            }
            case RaftLogEntry_Type_DELETE:
                s = db_->Delete(wo, entry.delete_().key());
                break;
            case RaftLogEntry::DELETE_RANGE:
                s = db_->DeleteRange(wo, db_->DefaultColumnFamily(), entry.delete_range().start_key(), entry.delete_range().end_key());
                break;
            default:
                return absl::InvalidArgumentError("Unknown commit type");
        }

        if (!s.ok()) {
            return absl::InternalError(s.ToString());
        }
        return absl::OkStatus();
    }

private:
    rocksdb::DB* db_;
};

/**
 * @brief Server class for Watzlet data node.
 * 
 * This class manages the lifecycle of a Watzlet node, including RocksDB
 * initialization, RAFT consensus setup, and gRPC service.
 */
class WatzletServer {
public:
    /**
     * @brief Constructor for WatzletServer.
     * @param config Configuration for this Watzlet node.
     * @param global_config Global cluster configuration.
     */
    explicit WatzletServer(const WatzletConfig& config, const GlobalConfig& global_config);

    /** @brief Destructor for WatzletServer. */
    ~WatzletServer();

    /**
     * @brief Initialize the server components.
     * @return OK status if initialization succeeded, error otherwise.
     */
    absl::Status Initialize();

    /** @brief Run the server and block until shutdown. */
    void Run();

    /** @brief Stop the server and all its components. */
    void Stop();

private:
    WatzletConfig config_;
    GlobalConfig global_config_;
    std::shared_ptr<prometheus::Registry> registry_;
    
    std::unique_ptr<rocksdb::DB> db_;
    
    std::unique_ptr<WatzletRaftNode> raft_node_;
    std::unique_ptr<WatzletServiceImpl> service_;
    std::unique_ptr<grpc::Server> grpc_server_;
    
    std::unique_ptr<HttpServer> http_server_;
    
    std::atomic<bool> running_{false};
};

} // namespace watzdb

#endif // WATZDB_WATZLET_SERVER_H
