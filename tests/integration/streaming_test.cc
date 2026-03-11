#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include <filesystem>
#include "services/watzlet/watzlet_service.h"
#include "watzlet.grpc.pb.h"

namespace watzdb {

class StreamingTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path = "/tmp/streaming_test_db";
        std::filesystem::remove_all(db_path);
        rocksdb::Options options;
        options.create_if_missing = true;
        rocksdb::DB* db_raw;
        rocksdb::DB::Open(options, db_path, &db_raw);
        db.reset(db_raw);
        
        service = std::make_unique<WatzletServiceImpl>(std::move(db), 0, 3, 5, std::vector<std::string>{}, 0);
        service->SetLeaderForTests(true);

        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:50071", grpc::InsecureServerCredentials());
        builder.RegisterService(service.get());
        server = builder.BuildAndStart();
        
        channel = grpc::CreateChannel("127.0.0.1:50071", grpc::InsecureChannelCredentials());
        stub = Watzlet::NewStub(channel);
    }

    void TearDown() override {
        server->Shutdown();
        service.reset();
        std::filesystem::remove_all(db_path);
    }

    std::string db_path;
    std::unique_ptr<rocksdb::DB> db;
    std::unique_ptr<WatzletServiceImpl> service;
    std::unique_ptr<grpc::Server> server;
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<Watzlet::Stub> stub;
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
 *
 * Writes a set of keys and then performs a range scan, asserting that
 * at least one page of results is returned and the stream completes OK.
 */
TEST_F(StreamingTest, ScanStreaming) {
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

} // namespace watzdb
