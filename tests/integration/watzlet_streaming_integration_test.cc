#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "tests/integration/test_utils.h"
#include "watzlet.grpc.pb.h"

namespace watzdb {

class StreamingTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 0;
        options.num_shards = 1;
        options.watzlets_per_shard = 1;
        options.num_watzup = 0;
        options.base_port = 50700;
        options.base_dir = "/tmp/streaming_test_db_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        options.use_raft = false;

        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();

        cluster->GetWatzlet(0, 0, 0)->GetService()->SetLeaderForTests(true);
    }

    void TearDown() override {
        if (cluster) cluster->Stop();
        cluster.reset();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

// Helper to find a key for shard 0
std::string GetKeyForShard0(int i) {
    std::string k = "aaa" + std::to_string(i);
    auto maps_to_shard = [](const std::string& key){
        std::string pref = key.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (h % 5) == 0;
    };
    while(!maps_to_shard(k)) {
        k[0]++;
    }
    return k;
}

/**
 * @brief Verifies client-streaming WriteBatch RPC to Watzlet.
 *
 * Ensures multiple batch chunks can be streamed to the server and committed,
 * and that values are retrievable afterward via Get.
 */
TEST_F(StreamingTest, WriteBatchStreaming) {
    auto channel = grpc::CreateChannel(cluster->GetWatzletAddress(0, 0, 0), grpc::InsecureChannelCredentials());
    auto stub = Watzlet::NewStub(channel);

    grpc::ClientContext context;
    WriteBatchResponse response;
    auto writer = stub->WriteBatch(&context, &response);
    
    for (int i = 0; i < 10; ++i) {
        WriteBatchRequest req;
        auto put = req.add_puts();
        put->set_key(GetKeyForShard0(i));
        put->mutable_value()->set_content("val" + std::to_string(i));
        ASSERT_TRUE(writer->Write(req));
    }
    writer->WritesDone();
    auto s = writer->Finish();
    ASSERT_TRUE(s.ok());
    ASSERT_EQ(response.status().code(), Status::OK);

    // Verify
    for (int i = 0; i < 10; ++i) {
        grpc::ClientContext gctx;
        GetRequest greq;
        greq.set_key(GetKeyForShard0(i));
        GetResponse gresp;
        stub->Get(&gctx, greq, &gresp);
        ASSERT_EQ(gresp.value().content(), "val" + std::to_string(i));
    }
}

/**
 * @brief Verifies server-streaming Scan RPC from Watzlet.
 */
TEST_F(StreamingTest, ScanStreaming) {
    auto channel = grpc::CreateChannel(cluster->GetWatzletAddress(0, 0, 0), grpc::InsecureChannelCredentials());
    auto stub = Watzlet::NewStub(channel);

    // Put some data via RPC
    for (int i = 0; i < 50; ++i) {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_key(GetKeyForShard0(i));
        req.mutable_value()->set_content("v" + std::to_string(i));
        PutResponse resp;
        auto s = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    {
        grpc::ClientContext context;
        ScanRequest request;
        request.set_start_key("a");
        request.set_end_key("z");
        auto reader = stub->Scan(&context, request);
        
        ScanResponse resp;
        int total = 0;
        while (reader->Read(&resp)) {
            total += resp.kvs_size();
        }
        auto s = reader->Finish();
        ASSERT_TRUE(s.ok());
        ASSERT_GT(total, 0);
    }
}

} // namespace watzdb
