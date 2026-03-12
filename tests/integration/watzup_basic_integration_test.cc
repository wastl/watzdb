#include <gtest/gtest.h>
#include "tests/integration/test_utils.h"
#include "watzup.grpc.pb.h"

namespace watzdb {

class WatzupIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 3;
        options.num_shards = 5;
        options.watzlets_per_shard = 1;
        options.num_watzup = 2;
        options.base_port = 51000;
        options.base_dir = "/tmp/watzup_integration_test_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        options.use_raft = false;
        
        cluster = std::make_unique<InProcessCluster>(options);
        // Add 2 more clusters for failover tests
        cluster->AddCluster(options);
        cluster->AddCluster(options);
        
        cluster->Start();

        // Standard setup for tests: Cluster 0 is leader for shard 0
        cluster->GetWatzmann(0, 0)->GetService()->SetLeaderForTests(true);
        cluster->GetWatzlet(0, 0, 0)->GetService()->SetLeaderForTests(true);
        
        // Register Cluster 0 shard 0 with Cluster 0 Watzmann
        {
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
        }
    }

    void TearDown() override {
        if (cluster) cluster->Stop();
        cluster.reset();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Verifies basic end-to-end Put/Get through Watzup.
 */
TEST_F(WatzupIntegrationTest, BasicReadWrite) {
    std::string nearest_watzup = cluster->GetWatzupAddress(0, 0);
    auto channel = grpc::CreateChannel(nearest_watzup, grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);

    // Prefix "aaa" hashes to shard 1 with 5 shards.
    // In SetUp we marked cluster 0 shard 0 as leader.
    // Let's use a key that hashes to shard 0 if we want it to succeed easily.
    // hash("aac") % 5 = 0.
    std::string key = "aac1"; 

    // Put
    {
        PutRequest req;
        req.set_key(key);
        req.mutable_value()->set_content("val1");
        PutResponse resp;
        grpc::ClientContext ctx;
        auto s = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Get
    {
        GetRequest req;
        req.set_key(key);
        GetResponse resp;
        grpc::ClientContext ctx;
        auto s = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "val1");
    }
}

/**
 * @brief Verifies Watzup’s ability to fail over to another cluster.
 *
 * Simulates a shard leader outage in one cluster, promotes a leader in a
 * different cluster, and verifies that Put/Get routed via Watzup succeed by
 * targeting the alternative cluster’s leader.
 */
TEST_F(WatzupIntegrationTest, FailoverToOtherCluster) {
    // Initial state: Cluster 0 is leader for shard 0 (set up in SetUp)
    std::string key = "aac1"; // hashes to shard 0
    
    // Now turn down cluster 0's shard 0
    cluster->GetWatzlet(0, 0, 0)->Stop();
    
    // Promote cluster 1's shard 0 to leader
    cluster->GetWatzlet(1, 0, 0)->GetService()->SetLeaderForTests(true);
    // Register with cluster 1 Watzmann
    {
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(1, 0), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        RegisterWatzletRequest req;
        req.set_shard_id(0);
        req.set_watzlet_id(0);
        req.set_grpc_address(cluster->GetWatzletAddress(1, 0, 0));
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        stub->RegisterWatzlet(&ctx, req, &resp);
    }

    // Try to write through cluster 0's Watzup (which has its own shard 0 down)
    std::string cluster0_watzup = cluster->GetWatzupAddress(0, 0);
    auto channel0 = grpc::CreateChannel(cluster0_watzup, grpc::InsecureChannelCredentials());
    auto stub0 = WatzupProxy::NewStub(channel0);

    // Put "aac1" (maps to shard 0)
    {
        PutRequest preq;
        preq.set_key(key);
        preq.mutable_value()->set_content("val_cross");
        PutResponse presp;
        grpc::ClientContext pctx;
        auto ps = stub0->Put(&pctx, preq, &presp);
        ASSERT_TRUE(ps.ok());
        ASSERT_EQ(presp.status().code(), Status::OK);
    }

    // Verify it's accessible (Watzup 0 should have found it in cluster 1)
    {
        GetRequest greq;
        greq.set_key(key);
        GetResponse gresp;
        grpc::ClientContext gctx;
        auto gs = stub0->Get(&gctx, greq, &gresp);
        ASSERT_TRUE(gs.ok());
        ASSERT_EQ(gresp.status().code(), Status::OK);
        ASSERT_EQ(gresp.value().content(), "val_cross");
    }
}

} // namespace watzdb
