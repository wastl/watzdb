#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "tests/integration/test_utils.h"
#include "watzmann.grpc.pb.h"

namespace watzdb {

class ReliabilityTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 1;
        options.num_shards = 1;
        options.watzlets_per_shard = 1;
        options.num_watzup = 1;
        options.base_port = 50800;
        options.base_dir = "/tmp/reliability_test_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        options.use_raft = false;

        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();

        cluster->GetWatzmann(0, 0)->GetService()->SetLeaderForTests(true);
    }

    void TearDown() override {
        if (cluster) cluster->Stop();
        cluster.reset();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Verifies Watzlet can re-register after a restart.
 */
TEST_F(ReliabilityTest, Watzlet_RestartAndReRegister_Success) {
    // Manually register Watzlet (to simulate heartbeat/registration logic)
    auto reg_watzlet = [&]() {
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        RegisterWatzletRequest req;
        req.set_shard_id(0);
        req.set_watzlet_id(0);
        req.set_grpc_address(cluster->GetWatzletAddress(0, 0, 0));
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        stub->RegisterWatzlet(&ctx, req, &resp);
    };

    reg_watzlet();
    auto info1 = cluster->GetWatzmann(0, 0)->GetService()->GetWatzlets();
    ASSERT_EQ(info1.size(), 1);
    auto last_seen1 = info1.begin()->second.last_seen;

    std::this_thread::sleep_for(std::chrono::seconds(1));

    // Simulate restart and re-register
    reg_watzlet();
    auto info2 = cluster->GetWatzmann(0, 0)->GetService()->GetWatzlets();
    ASSERT_EQ(info2.size(), 1);
    ASSERT_GT(info2.begin()->second.last_seen, last_seen1);
}

/**
 * @brief Verifies Watzup can re-register after a restart.
 */
TEST_F(ReliabilityTest, Watzup_RestartAndReRegister_Success) {
    auto reg_watzup = [&]() {
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        RegisterWatzupRequest req;
        req.set_grpc_address(cluster->GetWatzupAddress(0, 0));
        RegisterWatzupResponse resp;
        grpc::ClientContext ctx;
        stub->RegisterWatzup(&ctx, req, &resp);
    };

    reg_watzup();
    auto info1 = cluster->GetWatzmann(0, 0)->GetService()->GetWatzups();
    ASSERT_EQ(info1.size(), 1);
    auto last_seen1 = info1.begin()->second.last_seen;

    std::this_thread::sleep_for(std::chrono::seconds(1));

    reg_watzup();
    auto info2 = cluster->GetWatzmann(0, 0)->GetService()->GetWatzups();
    ASSERT_EQ(info2.size(), 1);
    ASSERT_GT(info2.begin()->second.last_seen, last_seen1);
}

} // namespace watzdb
