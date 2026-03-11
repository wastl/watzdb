#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"
#include "rocksdb/db.h"
#include <filesystem>

namespace watzdb {

class WatzletTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path = "/tmp/watzlet_test_db_" + std::to_string(rand());
        rocksdb::Options options;
        options.create_if_missing = true;
        rocksdb::DB* db_raw;
        rocksdb::DB::Open(options, db_path, &db_raw);
        db.reset(db_raw);
        
        registry = std::make_shared<prometheus::Registry>();
        service = std::make_unique<WatzletServiceImpl>(std::move(db), 0, 3, 5, std::vector<std::string>{}, 1);
    }

    void TearDown() override {
        service.reset();
        std::filesystem::remove_all(db_path);
    }

    std::string db_path;
    std::unique_ptr<rocksdb::DB> db;
    std::unique_ptr<WatzletServiceImpl> service;
    std::shared_ptr<prometheus::Registry> registry;
};

// Simple test to verify Put/Get path with leader override
/**
 * @brief Verifies Put and Get operations, including shard-specific access rules.
 */
TEST_F(WatzletTest, BasicPutGet) {
    service->SetLeaderForTests(true);

    // Ensure key maps to shard 0
    std::string test_key = "aaa";
    auto maps_to_shard = [&](const std::string& k){
        std::string pref = k.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (h % 5) == 0;
    };
    while(!maps_to_shard(test_key)) {
        if (++test_key[2] > 'z') { test_key[2] = 'a'; if (++test_key[1] > 'z') { test_key[1] = 'a'; ++test_key[0]; } }
    }

    grpc::CallbackServerContext ctx1;
    PutRequest preq;
    preq.set_key(test_key);
    preq.mutable_value()->set_content("val1");
    PutResponse presp;
    service->Put(&ctx1, &preq, &presp);
    ASSERT_EQ(presp.status().code(), Status::OK);

    grpc::CallbackServerContext ctx2;
    GetRequest greq;
    greq.set_key(test_key);
    GetResponse gresp;
    service->Get(&ctx2, &greq, &gresp);
    ASSERT_EQ(gresp.status().code(), Status::OK);
    ASSERT_EQ(gresp.value().content(), "val1");

    // Find a key that does NOT map to shard 0
    std::string wrong_key = "zzz";
    while(maps_to_shard(wrong_key)) {
        if (++wrong_key[2] > 'z') { wrong_key[2] = 'a'; if (++wrong_key[1] > 'z') { wrong_key[1] = 'a'; ++wrong_key[0]; } }
    }

    grpc::CallbackServerContext ctx3;
    GetRequest greq2;
    greq2.set_key(wrong_key);
    GetResponse gresp2;
    service->Get(&ctx3, &greq2, &gresp2);
    ASSERT_EQ(gresp2.status().code(), Status::WRONG_SHARD);

    // Test NOT_FOUND
    grpc::CallbackServerContext ctx4;
    GetRequest greq3;
    greq3.set_key(test_key + "_nonexistent");
    GetResponse gresp3;
    service->Get(&ctx4, &greq3, &gresp3);
    ASSERT_EQ(gresp3.status().code(), Status::NOT_FOUND);
}

/**
 * @brief Verifies Delete and range scan operations on the Watzlet storage.
 */
TEST_F(WatzletTest, DeleteAndScan) {
    service->SetLeaderForTests(true);
    auto maps_to_shard = [&](const std::string& k){
        std::string pref = k.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (h % 5) == 0;
    };

    // Helper to find next key for shard 0
    auto next_key = [&](std::string k) {
        do {
            if (++k[2] > 'z') { k[2] = 'a'; if (++k[1] > 'z') { k[1] = 'a'; ++k[0]; } }
        } while(!maps_to_shard(k));
        return k;
    };

    std::string k1 = "aaa";
    if (!maps_to_shard(k1)) k1 = next_key(k1);
    std::string k2 = next_key(k1);
    std::string k3 = next_key(k2);

    // Put 3 keys
    {
        PutRequest req; req.set_key(k1); req.mutable_value()->set_content("v1"); PutResponse resp;
        grpc::CallbackServerContext ctx; service->Put(&ctx, &req, &resp);
    }
    {
        PutRequest req; req.set_key(k2); req.mutable_value()->set_content("v2"); PutResponse resp;
        grpc::CallbackServerContext ctx; service->Put(&ctx, &req, &resp);
    }
    {
        PutRequest req; req.set_key(k3); req.mutable_value()->set_content("v3"); PutResponse resp;
        grpc::CallbackServerContext ctx; service->Put(&ctx, &req, &resp);
    }

    // Test Delete
    {
        DeleteRequest req; req.set_key(k1); DeleteResponse resp;
        grpc::CallbackServerContext ctx;
        service->Delete(&ctx, &req, &resp);
        ASSERT_EQ(resp.status().code(), Status::OK);

        GetRequest greq; greq.set_key(k1); GetResponse gresp;
        grpc::CallbackServerContext gctx;
        service->Get(&gctx, &greq, &gresp);
        ASSERT_EQ(gresp.status().code(), Status::NOT_FOUND);
    }

    // Test DeleteRange (k2 to k3 exclusive, so k2 is deleted)
    {
        DeleteRangeRequest req; req.set_start_key(k2); req.set_end_key(k3); DeleteRangeResponse resp;
        grpc::CallbackServerContext ctx;
        service->DeleteRange(&ctx, &req, &resp);
        ASSERT_EQ(resp.status().code(), Status::OK);

        GetRequest greq; greq.set_key(k2); GetResponse gresp;
        grpc::CallbackServerContext gctx;
        service->Get(&gctx, &greq, &gresp);
        ASSERT_EQ(gresp.status().code(), Status::NOT_FOUND);

        // k3 should still be there
        greq.set_key(k3);
        grpc::CallbackServerContext gctx2;
        service->Get(&gctx2, &greq, &gresp);
        ASSERT_EQ(gresp.status().code(), Status::OK);
        ASSERT_EQ(gresp.value().content(), "v3");
    }
}

TEST(WatzmannTest, ShardingLogic) {
    WatzmannServiceImpl service(3, 5);
    
    grpc::CallbackServerContext ctx1;
    LookupRequest req1;
    req1.set_key("aaakey1");
    LookupResponse resp1;
    service.Lookup(&ctx1, &req1, &resp1);
    
    grpc::CallbackServerContext ctx2;
    LookupRequest req2;
    req2.set_key("aaakey2");
    LookupResponse resp2;
    service.Lookup(&ctx2, &req2, &resp2);
    
    // Same prefix -> same shard
    ASSERT_EQ(resp1.shard_id(), resp2.shard_id());
    
    grpc::CallbackServerContext ctx3;
    LookupRequest req3;
    req3.set_key("zzzk1");
    LookupResponse resp3;
    service.Lookup(&ctx3, &req3, &resp3);
}

} // namespace watzdb
