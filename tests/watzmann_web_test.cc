#include <gtest/gtest.h>
#include <httplib.h>
#include "services/watzmann/watzmann_server.h"
#include "config.pb.h"
#include "watzmann.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <thread>
#include <chrono>

namespace watzdb {

class WatzmannWebTest : public ::testing::Test {
protected:
    void SetUp() override {
        WatzmannConfig config;
        config.set_rpc_port(50061);
        config.set_web_port(8061);
        config.set_prom_port(9061);
        config.set_server_id(1);
        config.set_raft_endpoint("none"); // Disable RAFT for simple web test

        server = std::make_unique<WatzmannServer>(config);
        server_thread = std::thread([this]() {
            server->Run();
        });

        // Wait for server to start
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    void TearDown() override {
        server->Stop();
        if (server_thread.joinable()) {
            server_thread.join();
        }
    }

    std::unique_ptr<WatzmannServer> server;
    std::thread server_thread;
};

TEST_F(WatzmannWebTest, StatusAndClusterPages) {
    httplib::Client cli("localhost", 8061);

    // 1. Check /status page (should NOT have registered services yet)
    auto res = cli.Get("/status");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("Watzmann Status"), std::string::npos);
    EXPECT_EQ(res->body.find("Registered Watzlets"), std::string::npos);
    EXPECT_EQ(res->body.find("Registered Watzups"), std::string::npos);

    // 2. Check /cluster page (should have tables but they should be empty or just headers)
    res = cli.Get("/cluster");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("Watzmann Status"), std::string::npos);
    EXPECT_NE(res->body.find("Registered Watzlets"), std::string::npos);
    EXPECT_NE(res->body.find("Registered Watzups"), std::string::npos);

    // 3. Register a Watzlet and a Watzup
    auto channel = grpc::CreateChannel("localhost:50061", grpc::InsecureChannelCredentials());
    auto stub = Watzmann::NewStub(channel);

    {
        RegisterWatzletRequest req;
        req.set_watzlet_id(0);
        req.set_address("localhost:50051");
        req.set_is_leader(true);
        req.set_web_port(8200);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->RegisterWatzlet(&ctx, req, &resp);
        if (!status.ok()) {
            std::cerr << "RegisterWatzlet failed: " << status.error_message() << std::endl;
        }
        EXPECT_TRUE(status.ok());
    }

    {
        RegisterWatzupRequest req;
        req.set_watzup_id(1);
        req.set_address("localhost:50071");
        req.set_web_port(8100);
        RegisterWatzupResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->RegisterWatzup(&ctx, req, &resp);
        if (!status.ok()) {
            std::cerr << "RegisterWatzup failed: " << status.error_message() << std::endl;
        }
        EXPECT_TRUE(status.ok());
    }

    // 4. Verify /cluster page now shows the registered entries
    res = cli.Get("/cluster");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("localhost:50051"), std::string::npos);
    EXPECT_NE(res->body.find("localhost:50071"), std::string::npos);
    EXPECT_NE(res->body.find("Healthy"), std::string::npos);

    // 5. Verify /status page STILL does NOT show them
    res = cli.Get("/status");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->body.find("localhost:50051"), std::string::npos);
    EXPECT_EQ(res->body.find("localhost:50071"), std::string::npos);
    
    // 6. Verify JSON output for /cluster
    cli.set_default_headers({{"Accept", "application/json"}});
    res = cli.Get("/cluster");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("\"shard_id\":0"), std::string::npos);
    EXPECT_NE(res->body.find("\"address\":\"localhost:50051\""), std::string::npos);
    EXPECT_NE(res->body.find("\"watzups\""), std::string::npos);
    EXPECT_NE(res->body.find("\"address\":\"localhost:50071\""), std::string::npos);
}

} // namespace watzdb
