#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "tests/integration/test_utils.h"
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"

namespace watzdb {

class SingleClusterIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 1;
        options.num_shards = 5;
        options.watzlets_per_shard = 1;
        options.num_watzup = 0;
        options.base_port = 50061;
        options.base_dir = "/tmp/watzlet_int_test";
        options.use_raft = false;

        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();

        // Assign Watzmann leader for tests
        cluster->GetWatzmann(0, 0)->GetService()->SetLeaderForTests(true);

        // Manually register each shard's watzlet with Watzmann; shard i -> watzlet index 0
        for (int i = 0; i < 5; ++i) {
            // Mark each watzlet as leader for tests to keep routing simple
            cluster->GetWatzlet(0, i, 0)->GetService()->SetLeaderForTests(true);

            auto channel = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
            auto stub = Watzmann::NewStub(channel);
            RegisterWatzletRequest req;
            req.set_shard_id(i);
            req.set_watzlet_id(0);
            req.set_grpc_address(cluster->GetWatzletAddress(0, i, 0));
            req.set_is_leader(true);
            RegisterWatzletResponse resp;
            grpc::ClientContext ctx;
            auto s = stub->RegisterWatzlet(&ctx, req, &resp);
            ASSERT_TRUE(s.ok());
            ASSERT_EQ(resp.status().code(), Status::OK);
        }
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Integration test for a single WatzDB cluster with Watzmann and multiple Watzlets.
 *
 * Verifies that Watzlets can register with Watzmann, and that clients can find the
 * leader Watzlet for a given key via Watzmann and perform basic Put/Get operations.
 */
TEST_F(SingleClusterIntegrationTest, ClusterStartupAndBasicPutGet) {
    ASSERT_NE(cluster, nullptr);

    // For the deterministic setup, use a fixed prefix; table-aware hashing is handled by services.
    std::string key = "aaa:k1";

    // Lookup should return leader address for the mapped shard
    auto wchan = grpc::CreateChannel(cluster->GetWatzmannAddress(0, 0), grpc::InsecureChannelCredentials());
    auto wstub = Watzmann::NewStub(wchan);
    LookupRequest lreq;
    lreq.set_key(key);
    LookupResponse lresp;
    grpc::ClientContext lctx;
    auto ls = wstub->Lookup(&lctx, lreq, &lresp);
    ASSERT_TRUE(ls.ok());
    ASSERT_EQ(lresp.status().code(), Status::OK);
    
    int shard_id = lresp.shard_id();
    ASSERT_GE(shard_id, 0);
    ASSERT_EQ(lresp.leader_address(), cluster->GetWatzletAddress(0, shard_id, 0));

    // Use gRPC client to call Put/Get on the leader watzlet
    auto channel = grpc::CreateChannel(lresp.leader_address(), grpc::InsecureChannelCredentials());
    std::unique_ptr<Watzlet::Stub> stub = Watzlet::NewStub(channel);

    grpc::ClientContext pcctx;
    PutRequest preq;
    preq.set_key(key);
    preq.mutable_value()->set_content("v1");
    PutResponse presp;
    auto pr = stub->Put(&pcctx, preq, &presp);
    ASSERT_TRUE(pr.ok());
    ASSERT_EQ(presp.status().code(), Status::OK);

    grpc::ClientContext gcctx;
    GetRequest greq;
    greq.set_key(key);
    GetResponse gresp;
    auto gr = stub->Get(&gcctx, greq, &gresp);
    ASSERT_TRUE(gr.ok());
    ASSERT_EQ(gresp.status().code(), Status::OK);
    ASSERT_EQ(gresp.value().content(), "v1");
}

} // namespace watzdb
