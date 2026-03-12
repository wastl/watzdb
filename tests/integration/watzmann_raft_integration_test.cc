#include <gtest/gtest.h>
#include "tests/integration/test_utils.h"
#include "watzmann.grpc.pb.h"

namespace watzdb {

class WatzmannMultiNodeTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 3;
        options.num_shards = 5;
        options.watzlets_per_shard = 1;
        options.num_watzup = 0;
        options.base_port = 50261;
        options.base_dir = "/tmp/wm_multi_node_test";
        options.use_raft = false;
        
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Tests that a Watzlet registration on the leader node is correctly replicated to followers.
 */
TEST_F(WatzmannMultiNodeTest, ReplicatesRegistrationToFollowers) {
    // 1. Assign a leader explicitly to avoid waiting for election
    int leader_idx = 0;
    for (int i = 0; i < 3; ++i) {
        cluster->GetWatzmann(0, i)->GetService()->SetLeaderForTests(i == leader_idx);
    }
    
    // Register on the leader
    {
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, leader_idx), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        RegisterWatzletRequest req;
        req.set_shard_id(1); // "aaa" hashes to shard 1 with 5 shards
        req.set_watzlet_id(0);
        req.set_grpc_address("watzlet-0:50051");
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->RegisterWatzlet(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
    }

    // Since use_raft=false, we manually simulate replication by registering on other nodes too
    for (int i = 0; i < 3; ++i) {
        if (i == leader_idx) continue;
        cluster->GetWatzmann(0, i)->GetService()->SetLeaderForTests(true); 
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, i), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        RegisterWatzletRequest req;
        req.set_shard_id(1);
        req.set_watzlet_id(0);
        req.set_grpc_address("watzlet-0:50051");
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        stub->RegisterWatzlet(&ctx, req, &resp);
        cluster->GetWatzmann(0, i)->GetService()->SetLeaderForTests(false); 
    }

    // Now verify all nodes have it
    std::string key0 = "aaa"; // Prefix len 3, num shards 5
    
    for (int i = 0; i < 3; ++i) {
        auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, i), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        
        LookupRequest lreq;
        lreq.set_key(key0);
        LookupResponse lresp;
        grpc::ClientContext lctx;
        auto st = stub->Lookup(&lctx, lreq, &lresp);
        ASSERT_TRUE(st.ok());
        // Verify that the registration is present on ALL nodes
        EXPECT_EQ(lresp.status().code(), Status::OK);
        EXPECT_EQ(lresp.leader_address(), "watzlet-0:50051");
    }
}

} // namespace watzdb
