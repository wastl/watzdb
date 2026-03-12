#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "tests/integration/test_utils.h"
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"

namespace watzdb {

class MultiClusterIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 1;
        options.num_shards = 5;
        options.watzlets_per_shard = 1;
        options.num_watzup = 0;
        options.base_port = 50061;
        options.base_dir = "/tmp/watzlet_multi_test";
        options.use_raft = false;

        cluster = std::make_unique<InProcessCluster>(options);
        // Add 2 more clusters
        cluster->AddCluster(options);
        cluster->AddCluster(options);
        cluster->Start();

        // Setup Cluster 0 as the leader cluster for all shards
        cluster->GetWatzmann(0, 0)->GetService()->SetLeaderForTests(true);
        for (int i = 0; i < 5; ++i) {
            cluster->GetWatzlet(0, i, 0)->GetService()->SetLeaderForTests(true);
            
            // Register Cluster 0 watzlets with Cluster 0 Watzmann
            auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
            auto stub = Watzmann::NewStub(channel);
            RegisterWatzletRequest req;
            req.set_shard_id(i);
            req.set_watzlet_id(0);
            req.set_grpc_address(cluster->GetWatzletAddress(0, i, 0));
            req.set_is_leader(true);
            RegisterWatzletResponse resp;
            grpc::ClientContext ctx;
            stub->RegisterWatzlet(&ctx, req, &resp);
        }

        // Setup Cluster 1 as follower cluster
        cluster->GetWatzmann(1, 0)->GetService()->SetLeaderForTests(true); // Watzmann needs to be leader to serve Lookup
        for (int i = 0; i < 5; ++i) {
            cluster->GetWatzlet(1, i, 0)->GetService()->SetLeaderForTests(false);
            
            // Register Cluster 1 watzlets with Cluster 1 Watzmann as followers
            auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(1, 0), grpc::InsecureChannelCredentials());
            auto stub = Watzmann::NewStub(channel);
            RegisterWatzletRequest req;
            req.set_shard_id(i);
            req.set_watzlet_id(0);
            req.set_grpc_address(cluster->GetWatzletAddress(1, i, 0));
            req.set_is_leader(false);
            RegisterWatzletResponse resp;
            grpc::ClientContext ctx;
            stub->RegisterWatzlet(&ctx, req, &resp);
        }
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Verifies cross-cluster lookup and follower read semantics.
 */
TEST_F(MultiClusterIntegrationTest, CrossClusterLookupAndFollowerRead) {
    // With 5 shards, keys starting with "aac" map to shard 0.
    // (std::hash<std::string>{}("aac") % 5 == 0)
    std::string test_key = "aac1"; 

    // Write to Cluster 0 (Leader)
    {
        auto wchan = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
        auto wstub = Watzmann::NewStub(wchan);
        LookupRequest lreq;
        lreq.set_key(test_key);
        LookupResponse lresp;
        grpc::ClientContext lctx;
        auto ls = wstub->Lookup(&lctx, lreq, &lresp);
        ASSERT_TRUE(ls.ok());
        ASSERT_EQ(lresp.status().code(), Status::OK);
        // Should be shard 0
        ASSERT_EQ(lresp.shard_id(), 0);
        ASSERT_FALSE(lresp.leader_address().empty());

        auto channel = grpc::CreateChannel(lresp.leader_address(), grpc::InsecureChannelCredentials());
        auto stub = Watzlet::NewStub(channel);
        grpc::ClientContext cctx;
        PutRequest preq;
        preq.set_key(test_key);
        preq.mutable_value()->set_content("multi_val");
        PutResponse presp;
        auto s = stub->Put(&cctx, preq, &presp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(presp.status().code(), Status::OK);
    }

    // Read from Cluster 1 (Follower)
    {
        auto wchan = grpc::CreateChannel(cluster->GetWatzmannAddress(1, 0), grpc::InsecureChannelCredentials());
        auto wstub = Watzmann::NewStub(wchan);
        LookupRequest lreq;
        lreq.set_key(test_key);
        LookupResponse lresp;
        grpc::ClientContext lctx;
        auto ls = wstub->Lookup(&lctx, lreq, &lresp);
        ASSERT_TRUE(ls.ok());
        
        // In Cluster 1, we registered watzlets but set is_leader=false.
        // Watzmann should return NOT_FOUND for leader_address but include follower_addresses.
        EXPECT_EQ(lresp.status().code(), Status::NOT_FOUND);
        EXPECT_EQ(lresp.shard_id(), 0);
        EXPECT_TRUE(lresp.leader_address().empty());
        EXPECT_GT(lresp.follower_addresses_size(), 0);
    }
}

} // namespace watzdb
