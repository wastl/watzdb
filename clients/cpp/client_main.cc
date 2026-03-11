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
    WatzdbClient(const std::vector<std::string>& watzup_addresses) {
        if (watzup_addresses.empty()) return;
        
        std::string target;
        for (size_t i = 0; i < watzup_addresses.size(); ++i) {
            if (i > 0) target += ",";
            target += watzup_addresses[i];
        }
        
        grpc::ChannelArguments args;
        args.SetLoadBalancingPolicyName("round_robin");
        auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
        stub_ = WatzupProxy::NewStub(channel);
    }

    grpc::Status Put(const std::string& key, const std::string& value) {
        if (!stub_) return grpc::Status(grpc::StatusCode::INTERNAL, "No stub");
        PutRequest req;
        req.set_key(key);
        req.mutable_value()->set_content(value);
        req.mutable_value()->set_content_type(Value::TEXT);
        PutResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        return stub_->Put(&context, req, &resp);
    }

    grpc::Status Get(const std::string& key, std::string* value) {
        if (!stub_) return grpc::Status(grpc::StatusCode::INTERNAL, "No stub");
        GetRequest req;
        req.set_key(key);
        GetResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        grpc::Status status = stub_->Get(&context, req, &resp);
        if (status.ok() && resp.status().code() == Status::OK) {
            *value = resp.value().content();
        }
        return status;
    }

private:
    std::unique_ptr<WatzupProxy::Stub> stub_;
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
