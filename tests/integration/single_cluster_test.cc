#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"

namespace watzdb {

class SingleClusterIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Setup 1 Watzmann master
        watzmann_registry = std::make_shared<prometheus::Registry>();
        watzmann_service = std::make_unique<WatzmannServiceImpl>(3, 5, watzmann_registry.get());
        
        grpc::ServerBuilder w_builder;
        w_builder.AddListeningPort("127.0.0.1:50061", grpc::InsecureServerCredentials());
        w_builder.RegisterService(static_cast<WatzletRegistry::Service*>(watzmann_service.get()));
        w_builder.RegisterService(static_cast<Watzup::Service*>(watzmann_service.get()));
        watzmann_server = w_builder.BuildAndStart();

        // Setup 5 Watzlets
        for (int i = 0; i < 5; ++i) {
            std::string db_path = "/tmp/watzlet_int_test_" + std::to_string(i);
            std::filesystem::remove_all(db_path);
            rocksdb::Options options;
            options.create_if_missing = true;
            rocksdb::DB* db_raw;
            rocksdb::DB::Open(options, db_path, &db_raw);
            
            auto registry = std::make_shared<prometheus::Registry>();
            watzlet_registries.push_back(registry);
            
            // For integration test, we might want to mock raft or use a real one.
            // Using nullptr for raft_instance means it won't be a leader, so we can't test writes easily
            // unless we mock it.
            auto service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), i, 3, 5, nuraft::ptr<nuraft::raft_server>(), registry.get(), "");
            
            grpc::ServerBuilder b;
            std::string addr = "127.0.0.1:" + std::to_string(50051 + i);
            b.AddListeningPort(addr, grpc::InsecureServerCredentials());
            b.RegisterService(service.get());
            watzlet_servers.push_back(b.BuildAndStart());
            watzlet_services.push_back(std::move(service));
            watzlet_db_paths.push_back(db_path);
        }
    }

    void TearDown() override {
        for (auto& s : watzlet_servers) s->Shutdown();
        watzmann_server->Shutdown();
        for (const auto& p : watzlet_db_paths) std::filesystem::remove_all(p);
    }

    std::unique_ptr<WatzmannServiceImpl> watzmann_service;
    std::unique_ptr<grpc::Server> watzmann_server;
    std::shared_ptr<prometheus::Registry> watzmann_registry;

    std::vector<std::unique_ptr<WatzletServiceImpl>> watzlet_services;
    std::vector<std::unique_ptr<grpc::Server>> watzlet_servers;
    std::vector<std::shared_ptr<prometheus::Registry>> watzlet_registries;
    std::vector<std::string> watzlet_db_paths;
};

TEST_F(SingleClusterIntegrationTest, ClusterStartupAndBasicPutGet) {
    ASSERT_NE(watzmann_server, nullptr);
    ASSERT_EQ(watzlet_servers.size(), 5);

    // Mark shard 0 as leader for test and register all watzlets with Watzmann
    watzlet_services[0]->SetLeaderForTests(true);
    for (int i = 0; i < 5; ++i) {
        grpc::ServerContext ctx;
        RegisterRequest req;
        req.set_watzlet_id(i);
        req.set_address("127.0.0.1:" + std::to_string(50051 + i));
        req.set_num_keys(0);
        req.set_data_size(0);
        req.set_is_leader(i == 0);
        RegisterResponse resp;
        auto s = watzmann_service->Register(&ctx, &req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Find a key that maps to shard 0 given prefix length = 3 and total shards = 5
    std::string key_prefix = "aaa";
    auto maps_to_shard = [&](const std::string& k){
        std::string pref = k.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (h % 5) == 0;
    };
    while (!maps_to_shard(key_prefix)) {
        // simple increment last char
        if (++key_prefix[2] > 'z') { key_prefix[2] = 'a'; if (++key_prefix[1] > 'z') { key_prefix[1] = 'a'; ++key_prefix[0]; } }
    }
    std::string key = key_prefix + ":k1";

    // Lookup should return leader address for shard 0
    grpc::ServerContext lctx;
    LookupRequest lreq;
    lreq.set_key(key);
    LookupResponse lresp;
    auto ls = watzmann_service->Lookup(&lctx, &lreq, &lresp);
    ASSERT_TRUE(ls.ok());
    ASSERT_EQ(lresp.status().code(), Status::OK);
    ASSERT_EQ(lresp.shard_id(), 0);
    ASSERT_EQ(lresp.leader_address(), "127.0.0.1:50051");

    // Use gRPC client to call Put/Get on the leader watzlet
    auto channel = grpc::CreateChannel(lresp.leader_address(), grpc::InsecureChannelCredentials());
    std::unique_ptr<Watzlet::Stub> stub = Watzlet::NewStub(channel);

    grpc::ClientContext pcctx;
    PutRequest preq;
    preq.set_key(key);
    preq.set_value("v1");
    PutResponse presp;
    auto pr = stub->Put(&pcctx, preq, &presp);
    ASSERT_TRUE(pr.ok());
    ASSERT_EQ(presp.status().code(), Status::OK);

    grpc::ClientContext gcctx;
    GetRequest greq;
    greq.set_key(key);
    GetResponse gresp;
    auto gr = stub->Get(&gcctx, greq, &gresp);
    ASSERT_TRUE(gr.ok());
    ASSERT_EQ(gresp.status().code(), Status::OK);
    ASSERT_EQ(gresp.value(), "v1");
}

} // namespace watzdb
