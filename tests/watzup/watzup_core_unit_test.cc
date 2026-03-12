#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzup/watzup_server.h"
#include "services/watzup/watzup_service.h"
#include "config.pb.h"
#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"

namespace watzdb {

class WatzupServerTest : public ::testing::Test {
protected:
    void SetUp() override {
        config_.mutable_rpc()->set_port(50054);
        config_.mutable_web()->set_port(8085);
        
        GlobalConfig global_cfg;
        auto* cluster = global_cfg.add_clusters();
        cluster->add_watzup()->CopyFrom(config_);
        
        server = std::make_unique<WatzupServer>(config_, global_cfg);
    }

    WatzupConfig config_;
    std::unique_ptr<WatzupServer> server;
};

/**
 * @brief Verifies Watzup server lifecycle (Initialize, Run, Stop).
 */
TEST_F(WatzupServerTest, Lifecycle_InitializeRunStop_Success) {
    auto status = server->Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([this]() { server->Run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    server->Stop();
    if (t.joinable()) t.join();
}

/**
 * @brief Verifies that the Watzup RPC service responds to a basic Get request.
 */
TEST_F(WatzupServerTest, RPCService_BasicGet_ReturnsOk) {
    auto status = server->Initialize();
    ASSERT_TRUE(status.ok()) << status.message();
    
    std::thread t([this]() { server->Run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    
    auto channel = grpc::CreateChannel("localhost:50054", grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);
    
    GetRequest greq;
    greq.set_key("test_key");
    GetResponse gresp;
    grpc::ClientContext gctx;
    
    auto gstatus = stub->Get(&gctx, greq, &gresp);
    EXPECT_TRUE(gstatus.ok());
    
    server->Stop();
    if (t.joinable()) t.join();
}

} // namespace watzdb
