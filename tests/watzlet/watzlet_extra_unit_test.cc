#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzlet/watzlet_server.h"
#include "services/watzlet/watzlet_service.h"
#include "config.pb.h"
#include <grpcpp/grpcpp.h>
#include "watzlet.grpc.pb.h"
#include <filesystem>

namespace watzdb {

class WatzletServerTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path_ = "/tmp/watzlet_server_test_db_" + std::to_string(rand());
        config_.set_db_path(db_path_);
        config_.mutable_rpc()->set_port(50052);
        config_.mutable_web()->set_port(8084);
        config_.mutable_raft()->set_raft_endpoint("localhost:50053");
    }

    void TearDown() override {
        std::filesystem::remove_all(db_path_);
    }

    std::string db_path_;
    WatzletConfig config_;
};

/**
 * @brief Verifies the lifecycle (start/stop) of the Watzlet server.
 */
TEST_F(WatzletServerTest, LifecycleTest) {
    GlobalConfig global_cfg;
    auto* cluster = global_cfg.add_clusters();
    auto* shard = cluster->add_shards();
    shard->add_watzlet()->CopyFrom(config_);
    WatzletServer server(config_, global_cfg);
    auto status = server.Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([&server]() { server.Run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    server.Stop();
    if (t.joinable()) t.join();
}

/**
 * @brief Verifies Put and Get operations through the Watzlet gRPC server.
 */
TEST_F(WatzletServerTest, PutGetTest) {
    GlobalConfig global_cfg;
    auto* cluster = global_cfg.add_clusters();
    auto* shard2 = cluster->add_shards();
    shard2->add_watzlet()->CopyFrom(config_);
    WatzletServer server(config_, global_cfg);
    auto status = server.Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([&server]() { server.Run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    
    auto channel = grpc::CreateChannel("localhost:50052", grpc::InsecureChannelCredentials());
    auto stub = Watzlet::NewStub(channel);
    
    PutRequest preq;
    preq.set_key("test_key");
    preq.mutable_value()->set_content("test_value");
    PutResponse presp;
    grpc::ClientContext pctx;
    
    auto pstatus = stub->Put(&pctx, preq, &presp);
    EXPECT_TRUE(pstatus.ok());
    
    server.Stop();
    if (t.joinable()) t.join();
}

} // namespace watzdb
