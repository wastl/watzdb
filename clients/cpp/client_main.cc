#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include <random>
#include <algorithm>

namespace watzdb {

class WatzdbClient {
public:
    WatzdbClient(const std::vector<std::string>& watzup_addresses) 
        : watzup_addresses_(watzup_addresses) {}

    grpc::Status Put(const std::string& key, const std::string& value) {
        auto stub = GetWatzupStub();
        WatzupPutRequest req;
        req.set_key(key);
        req.set_value(value);
        WatzupPutResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        return stub->Put(&context, req, &resp);
    }

    grpc::Status Get(const std::string& key, std::string* value) {
        auto stub = GetWatzupStub();
        WatzupGetRequest req;
        req.set_key(key);
        WatzupGetResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        grpc::Status status = stub->Get(&context, req, &resp);
        if (status.ok() && resp.status().code() == Status::OK) {
            *value = resp.value();
        }
        return status;
    }

private:
    std::string getNearestCluster() {
        if (watzup_addresses_.empty()) return "";
        static std::mt19937 g(std::random_device{}());
        std::uniform_int_distribution<> dis(0, watzup_addresses_.size() - 1);
        return watzup_addresses_[dis(g)];
    }

    std::unique_ptr<WatzupProxy::Stub> GetWatzupStub() {
        std::string addr = getNearestCluster();
        auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
        return WatzupProxy::NewStub(channel);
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
