#ifndef WATZDB_WATZUP_SERVICE_H
#define WATZDB_WATZUP_SERVICE_H

#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"
#include "config.pb.h"
#include <mutex>
#include <map>

namespace watzdb {

class WatzupProxyImpl final : public WatzupProxy::Service {
public:
    WatzupProxyImpl(const std::string& local_cluster_id, const GlobalConfig& config);

    grpc::Status Put(grpc::ServerContext* context, const WatzupPutRequest* request, WatzupPutResponse* response) override;
    grpc::Status Get(grpc::ServerContext* context, const WatzupGetRequest* request, WatzupGetResponse* response) override;
    grpc::Status Delete(grpc::ServerContext* context, const WatzupDeleteRequest* request, WatzupDeleteResponse* response) override;
    grpc::Status DeleteRange(grpc::ServerContext* context, const WatzupDeleteRangeRequest* request, WatzupDeleteRangeResponse* response) override;
    grpc::Status Scan(grpc::ServerContext* context, const WatzupScanRequest* request, grpc::ServerWriter<WatzupScanResponse>* writer) override;
    grpc::Status WriteBatch(grpc::ServerContext* context, grpc::ServerReader<WatzupWriteBatchRequest>* reader, WatzupWriteBatchResponse* response) override;

private:
    struct ClusterStubs {
        std::vector<std::unique_ptr<Watzmann::Stub>> watzmann_stubs;
        // Map from address to stub
        std::map<std::string, std::unique_ptr<Watzlet::Stub>> watzlet_stubs;
        std::mutex mutex;
    };

    Watzlet::Stub* GetWatzletStub(const std::string& address, ClusterStubs& stubs);
    LookupResponse LookupKey(const std::string& key, const std::string& cluster_id);
    
    std::string local_cluster_id_;
    GlobalConfig config_;
    std::map<std::string, std::unique_ptr<ClusterStubs>> clusters_;
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SERVICE_H
