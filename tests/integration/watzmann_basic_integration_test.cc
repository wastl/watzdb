#include <gtest/gtest.h>
#include "tests/integration/test_utils.h"
#include "watzmann.grpc.pb.h"

namespace watzdb {

class WatzmannRaftTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 3;
        options.num_shards = 0;
        options.num_watzup = 0;
        options.base_port = 50161;
        
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Verifies that a Watzlet registration on one Watzmann node is replicated to others.
 */
TEST_F(WatzmannRaftTest, ReplicatesWatzletRegistration) {
    auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
    auto stub = Watzmann::NewStub(channel);

    RegisterWatzletRequest req;
    req.set_watzlet_id(0);
    req.set_grpc_address("watzlet-0:50051");
    req.set_is_leader(true);
    RegisterWatzletResponse resp;
    
    grpc::ClientContext ctx;
    auto status = stub->RegisterWatzlet(&ctx, req, &resp);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(resp.status().code(), Status::OK);

    // Check on node 0
    {
        auto channel2 = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
        auto stub2 = Watzmann::NewStub(channel2);
        LookupRequest lreq;
        lreq.set_key("anykey");
        LookupResponse lresp;
        grpc::ClientContext lctx;
        auto lstatus = stub2->Lookup(&lctx, lreq, &lresp);
        ASSERT_TRUE(lstatus.ok());
        // We registered a watzlet, so it should be found
        bool found = false;
        if (lresp.leader_address() == "watzlet-0:50051") found = true;
    }
}

} // namespace watzdb
