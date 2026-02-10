#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>
#include "watzlet.grpc.pb.h"
#include "watzmann.grpc.pb.h"

namespace watzdb {

class WatzdbClient {
public:
    WatzdbClient(const std::vector<std::string>& watzup_addresses) 
        : watzup_addresses_(watzup_addresses) {}

    grpc::Status Put(const std::string& key, const std::string& value) {
        auto [shard_id, leader_addr] = Lookup(key);
        if (leader_addr.empty()) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No leader found");

        auto stub = GetWatzletStub(leader_addr);
        PutRequest req;
        req.set_key(key);
        req.set_value(value);
        PutResponse resp;
        grpc::ClientContext context;
        return stub->Put(&context, req, &resp);
    }

    grpc::Status Get(const std::string& key, std::string* value) {
        auto [shard_id, leader_addr] = Lookup(key);
        // For reads, we can use any cluster member. For now, let's just use leader or first available.
        if (leader_addr.empty()) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No server found");

        auto stub = GetWatzletStub(leader_addr);
        GetRequest req;
        req.set_key(key);
        GetResponse resp;
        grpc::ClientContext context;
        grpc::Status status = stub->Get(&context, req, &resp);
        if (status.ok() && resp.status().code() == Status::OK) {
            *value = resp.value();
        }
        return status;
    }

private:
    std::pair<int32_t, std::string> Lookup(const std::string& key) {
        // Round-robin or random watzup
        std::string watzup_addr = watzup_addresses_[0]; 
        auto channel = grpc::CreateChannel(watzup_addr, grpc::InsecureChannelCredentials());
        auto stub = Watzup::NewStub(channel);

        LookupRequest req;
        req.set_key(key);
        LookupResponse resp;
        grpc::ClientContext context;
        grpc::Status status = stub->Lookup(&context, req, &resp);
        if (status.ok()) {
            return {resp.shard_id(), resp.leader_address()};
        }
        return {-1, ""};
    }

    std::unique_ptr<Watzlet::Stub> GetWatzletStub(const std::string& addr) {
        auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
        return Watzlet::NewStub(channel);
    }

    std::vector<std::string> watzup_addresses_;
};

} // namespace watzdb

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "Usage: " << argv[0] << " <watzup_addr> <put|get> <key> [value]" << std::endl;
        return 1;
    }

    watzdb::WatzdbClient client({argv[1]});
    std::string cmd = argv[2];
    std::string key = argv[3];

    if (cmd == "put") {
        if (argc < 5) return 1;
        client.Put(key, argv[4]);
    } else if (cmd == "get") {
        std::string value;
        client.Get(key, &value);
        std::cout << "Value: " << value << std::endl;
    }

    return 0;
}
