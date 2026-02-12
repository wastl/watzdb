#ifndef WATZDB_WATZMANN_SERVICE_H
#define WATZDB_WATZMANN_SERVICE_H

#include <memory>
#include <string>
#include <map>
#include <mutex>
#include <grpcpp/grpcpp.h>
#include "watzmann.grpc.pb.h"
#include <prometheus/registry.h>
#include <prometheus/counter.h>
#include <libnuraft/nuraft.hxx>
#include <atomic>

namespace watzdb {

struct WatzletInfo {
    int32_t id;
    std::string address;
    int64_t num_keys;
    int64_t data_size;
    bool is_leader;
    std::chrono::system_clock::time_point last_seen;
};

class WatzmannServiceImpl final : public WatzletRegistry::Service, public Watzup::Service {
public:
    WatzmannServiceImpl(int32_t prefix_len, int32_t num_shards, nuraft::ptr<nuraft::raft_server> raft, prometheus::Registry* reg);

    grpc::Status Register(grpc::ServerContext* context, const RegisterRequest* request, RegisterResponse* response) override;
    grpc::Status Lookup(grpc::ServerContext* context, const LookupRequest* request, LookupResponse* response) override;

    std::map<int32_t, WatzletInfo> GetWatzlets();

    // RAFT callback
    void ApplyRegister(const RegisterRequest& request);

    bool IsLeader();

private:
    int32_t prefix_len_;
    int32_t num_shards_;
    nuraft::ptr<nuraft::raft_server> raft_instance_;
    std::mutex mutex_;
    std::map<int32_t, WatzletInfo> watzlets_;
    std::map<int32_t, std::string> leaders_;
    prometheus::Family<prometheus::Counter>* rpc_counter_{nullptr};
};

} // namespace watzdb

#endif
