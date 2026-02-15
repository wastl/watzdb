#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"
#include "services/watzup/watzup_service.h"

namespace watzdb {

class ReliabilityTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Setup 1 Watzmann master
        watzmann_service = std::make_unique<WatzmannServiceImpl>(3, 5, nullptr);
        grpc::ServerBuilder w_builder;
        w_builder.AddListeningPort("127.0.0.1:50061", grpc::InsecureServerCredentials());
        w_builder.RegisterService(watzmann_service.get());
        watzmann_server = w_builder.BuildAndStart();
    }

    void TearDown() override {
        watzmann_server->Shutdown();
        for (const auto& p : db_paths) std::filesystem::remove_all(p);
    }

    std::unique_ptr<WatzmannServiceImpl> watzmann_service;
    std::unique_ptr<grpc::Server> watzmann_server;
    std::vector<std::string> db_paths;
};

TEST_F(ReliabilityTest, WatzletRestartReliability) {
    std::string db_path = "/tmp/watzlet_rel_test";
    std::filesystem::remove_all(db_path);
    db_paths.push_back(db_path);
    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::DB* db_raw;
    rocksdb::DB::Open(options, db_path, &db_raw);

    {
        auto service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), 0, 3, 5, std::shared_ptr<RaftInterface>(), std::vector<std::string>{"127.0.0.1:50061"});
        service->SetRpcPort(50051);
        service->SetHeartbeatInterval(1); // 1 second heartbeat
        
        grpc::ServerBuilder b;
        b.AddListeningPort("127.0.0.1:50051", grpc::InsecureServerCredentials());
        b.RegisterService(service.get());
        auto server = b.BuildAndStart();

        // Wait for registration
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto watzlets = watzmann_service->GetWatzlets();
        ASSERT_EQ(watzlets.count(0), 1);
        // address might be hostname:port
        ASSERT_NE(watzlets[0].address.find(":50051"), std::string::npos);

        server->Shutdown();
    }

    // Now it's "crashed". Wait more than 30s to see it as Down in real UI, but here we just check last_seen.
    auto last_seen_before = watzmann_service->GetWatzlets()[0].last_seen;
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // Restart
    rocksdb::DB::Open(options, db_path, &db_raw);
    {
        auto service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), 0, 3, 5, std::shared_ptr<RaftInterface>(), std::vector<std::string>{"127.0.0.1:50061"});
        service->SetRpcPort(50051);
        service->SetHeartbeatInterval(1);
        
        grpc::ServerBuilder b;
        b.AddListeningPort("127.0.0.1:50051", grpc::InsecureServerCredentials());
        b.RegisterService(service.get());
        auto server = b.BuildAndStart();

        // Wait for re-registration
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto watzlets = watzmann_service->GetWatzlets();
        ASSERT_EQ(watzlets.count(0), 1);
        ASSERT_GT(watzlets[0].last_seen, last_seen_before);

        server->Shutdown();
    }
}

TEST_F(ReliabilityTest, WatzupRestartReliability) {
    GlobalConfig global_config;
    auto* cluster = global_config.add_clusters();
    cluster->set_cluster_id("1");
    cluster->add_watzmann_endpoints("127.0.0.1:50061");

    {
        auto service = std::make_unique<WatzupProxyImpl>("1", global_config);
        service->SetRpcPort(50071);
        service->SetHeartbeatInterval(1);
        
        grpc::ServerBuilder b;
        b.AddListeningPort("127.0.0.1:50071", grpc::InsecureServerCredentials());
        b.RegisterService(service.get());
        auto server = b.BuildAndStart();

        // Wait for registration
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto watzups = watzmann_service->GetWatzups();
        // ID is hostname:port
        char hostname[256];
        gethostname(hostname, sizeof(hostname));
        std::string expected_id = std::string(hostname) + ":50071";
        ASSERT_EQ(watzups.count(expected_id), 1);

        server->Shutdown();
    }

    auto watzups = watzmann_service->GetWatzups();
    char hostname[256];
    gethostname(hostname, sizeof(hostname));
    std::string expected_id = std::string(hostname) + ":50071";
    auto last_seen_before = watzups[expected_id].last_seen;
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // Restart
    {
        auto service = std::make_unique<WatzupProxyImpl>("1", global_config);
        service->SetRpcPort(50071);
        service->SetHeartbeatInterval(1);
        
        grpc::ServerBuilder b;
        b.AddListeningPort("127.0.0.1:50071", grpc::InsecureServerCredentials());
        b.RegisterService(service.get());
        auto server = b.BuildAndStart();

        // Wait for re-registration
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto watzups_after = watzmann_service->GetWatzups();
        ASSERT_EQ(watzups_after.count(expected_id), 1);
        ASSERT_GT(watzups_after[expected_id].last_seen, last_seen_before);

        server->Shutdown();
    }
}

} // namespace watzdb
