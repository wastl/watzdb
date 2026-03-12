#include <gtest/gtest.h>
#include "tests/integration/test_utils.h"
#include "watzlet.grpc.pb.h"
#include "watzup.grpc.pb.h"

namespace watzdb {

class TableTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 1;
        options.num_shards = 1;
        options.watzlets_per_shard = 1;
        options.num_watzup = 1;
        options.base_port = 50071;
        options.base_dir = "/tmp/watzlet_table_test_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        options.use_raft = false;
        
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();

        // Mark nodes as leaders
        cluster->GetWatzmann(0, 0)->GetService()->SetLeaderForTests(true);
        cluster->GetWatzlet(0, 0, 0)->GetService()->SetLeaderForTests(true);

        // Manually register Watzlet with Watzmann so routing works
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
 * @brief Verifies that Watzlet correctly isolates data between different tables.
 */
TEST_F(TableTest, WatzletTableIsolation) {
    auto channel = grpc::CreateChannel(cluster->GetWatzletAddress(0, 0, 0), grpc::InsecureChannelCredentials());
    auto stub = Watzlet::NewStub(channel);

    std::string key = "aaa:key1";
    
    // Put into Table A
    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_column_family("TableA");
        req.set_key(key);
        req.mutable_value()->set_content("valueA");
        PutResponse resp;
        auto status = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Put into Table B (same key)
    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_column_family("TableB");
        req.set_key(key);
        req.mutable_value()->set_content("valueB");
        PutResponse resp;
        auto status = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Get from Table A
    {
        grpc::ClientContext ctx;
        GetRequest req;
        req.set_column_family("TableA");
        req.set_key(key);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "valueA");
    }

    // Get from Table B
    {
        grpc::ClientContext ctx;
        GetRequest req;
        req.set_column_family("TableB");
        req.set_key(key);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "valueB");
    }

    // Get from Default table (empty) - should be NOT_FOUND if it's not there
    {
        grpc::ClientContext ctx;
        GetRequest req;
        req.set_key(key);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::NOT_FOUND);
    }
}

/**
 * @brief Verifies that Watzup correctly routes requests based on table-aware sharding.
 */
TEST_F(TableTest, WatzupTableAwareRouting) {
    auto channel = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0), grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);

    std::string keyA = "aaa:keyA";
    std::string keyB = "aaa:keyB";
    
    // Put via Watzup
    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_column_family("TableA");
        req.set_key(keyA);
        req.mutable_value()->set_content("valA");
        PutResponse resp;
        auto status = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_column_family("TableB");
        req.set_key(keyB);
        req.mutable_value()->set_content("valB");
        PutResponse resp;
        auto status = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Get via Watzup
    {
        grpc::ClientContext ctx;
        GetRequest req;
        req.set_column_family("TableA");
        req.set_key(keyA);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "valA");
    }

    {
        grpc::ClientContext ctx;
        GetRequest req;
        req.set_column_family("TableB");
        req.set_key(keyB);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "valB");
    }
}

} // namespace watzdb
