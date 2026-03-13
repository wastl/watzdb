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

    grpc::Status SqlQuery(const std::string& sql, SqlQueryResponse* response) {
        if (!stub_) return grpc::Status(grpc::StatusCode::INTERNAL, "No stub");
        SqlQueryRequest req;
        req.set_sql(sql);
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
        return stub_->SqlQuery(&context, req, response);
    }

private:
    std::unique_ptr<WatzupProxy::Stub> stub_;
};

} // namespace watzdb

static void PrintSqlResponse(const watzdb::SqlQueryResponse& resp) {
    if (resp.status().code() != watzdb::Status::OK) {
        std::cerr << "SQL error: " << resp.status().message() << std::endl;
        return;
    }
    // Print column headers
    for (int i = 0; i < resp.columns_size(); ++i) {
        if (i > 0) std::cout << "\t";
        std::cout << resp.columns(i);
    }
    if (resp.columns_size() > 0) std::cout << "\n";
    // Print rows
    for (int r = 0; r < resp.rows_size(); ++r) {
        const auto& row = resp.rows(r);
        for (int c = 0; c < row.values_size(); ++c) {
            if (c > 0) std::cout << "\t";
            std::cout << row.values(c).content();
        }
        std::cout << "\n";
    }
    std::cout << "(" << resp.rows_size() << " rows)" << std::endl;
}

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "Usage: " << argv[0] << " <watzup_addr> <put|get|sql> <key|query> [value]" << std::endl;
        return 1;
    }

    watzdb::WatzdbClient client({argv[1]});
    std::string cmd = argv[2];

    if (cmd == "put") {
        if (argc < 5) {
            std::cerr << "Usage: " << argv[0] << " <addr> put <key> <value>" << std::endl;
            return 1;
        }
        auto status = client.Put(argv[3], argv[4]);
        if (!status.ok()) {
            std::cerr << "Put failed: " << status.error_message() << std::endl;
            return 1;
        }
    } else if (cmd == "get") {
        if (argc < 4) {
            std::cerr << "Usage: " << argv[0] << " <addr> get <key>" << std::endl;
            return 1;
        }
        std::string value;
        auto status = client.Get(argv[3], &value);
        if (!status.ok()) {
            std::cerr << "Get failed: " << status.error_message() << std::endl;
            return 1;
        }
        std::cout << "Value: " << value << std::endl;
    } else if (cmd == "sql") {
        if (argc < 4) {
            std::cerr << "Usage: " << argv[0] << " <addr> sql <query>" << std::endl;
            return 1;
        }
        // Join remaining args as the query
        std::string query;
        for (int i = 3; i < argc; ++i) {
            if (i > 3) query += " ";
            query += argv[i];
        }
        watzdb::SqlQueryResponse resp;
        auto status = client.SqlQuery(query, &resp);
        if (!status.ok()) {
            std::cerr << "SQL RPC failed: " << status.error_message() << std::endl;
            return 1;
        }
        PrintSqlResponse(resp);
    } else {
        std::cerr << "Unknown command: " << cmd << std::endl;
        return 1;
    }

    return 0;
}
