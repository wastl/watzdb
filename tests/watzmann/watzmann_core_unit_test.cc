#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzmann/watzmann_server.h"
#include "services/watzmann/watzmann_service.h"
#include "config.pb.h"
#include <grpcpp/grpcpp.h>
#include "watzmann.grpc.pb.h"

namespace watzdb {

class WatzmannServerTest : public ::testing::Test {
protected:
    void SetUp() override {
        config_.mutable_rpc()->set_port(0); // Random port
        config_.mutable_web()->set_port(0); // Random port
        config_.mutable_raft()->set_raft_endpoint("localhost:0");
        // Speed up Raft for tests
        config_.mutable_raft()->set_heartbeat_interval_ms(100);
        config_.mutable_raft()->set_election_timeout_lower_ms(200);
        config_.mutable_raft()->set_election_timeout_upper_ms(400);
    }

    WatzmannConfig config_;
};

/**
 * @brief Verifies Watzmann server lifecycle (Initialize, Run, Stop) with a single-node cluster.
 */
TEST_F(WatzmannServerTest, Lifecycle_InitializeRunStop_Success) {
    GlobalConfig global_cfg;
    auto* cluster = global_cfg.add_clusters();
    cluster->add_watzmann()->CopyFrom(config_);
    WatzmannServer server(config_, global_cfg);
    auto status = server.Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([&server]() { server.Run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    server.Stop();
    if (t.joinable()) t.join();
}

/**
 * @brief Verifies that the Watzmann RPC service accepts a RegisterWatzlet call on a running server.
 */
TEST_F(WatzmannServerTest, RPCService_RegisterWatzlet_ReturnsOk) {
    // We need fixed ports for this to work easily without adding GetPort() to server
    config_.mutable_rpc()->set_port(50051);
    config_.mutable_web()->set_port(8083);
    
    GlobalConfig global_cfg;
    auto* cluster = global_cfg.add_clusters();
    cluster->add_watzmann()->CopyFrom(config_);
    WatzmannServer server(config_, global_cfg);
    auto status = server.Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([&server]() { server.Run(); });
    // Wait for server to start and Raft to elect leader (single node)
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());
    auto stub = Watzmann::NewStub(channel);
    
    RegisterWatzletRequest req;
    req.set_watzlet_id(1);
    req.set_grpc_address("localhost:6001");
    req.set_is_leader(true);
    RegisterWatzletResponse resp;
    grpc::ClientContext context;
    
    auto grpc_status = stub->RegisterWatzlet(&context, req, &resp);
    EXPECT_TRUE(grpc_status.ok());
    EXPECT_EQ(resp.status().code(), Status::OK);
    
    server.Stop();
    if (t.joinable()) t.join();
}

} // namespace watzdb
