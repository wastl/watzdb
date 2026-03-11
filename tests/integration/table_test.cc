#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"
#include "services/watzup/watzup_service.h"

namespace watzdb {

class TableIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Setup 1 Watzmann
        watzmann_service = std::make_unique<WatzmannServiceImpl>(3, 5);
        grpc::ServerBuilder w_builder;
        w_builder.AddListeningPort("127.0.0.1:50071", grpc::InsecureServerCredentials());
        w_builder.RegisterService(watzmann_service.get());
        watzmann_server = w_builder.BuildAndStart();

        // Setup 1 Watzlet (Shard 0)
        std::string db_path = "/tmp/watzlet_table_test";
        std::filesystem::remove_all(db_path);
        rocksdb::Options options;
        options.create_if_missing = true;
        rocksdb::DB* db_raw;
        rocksdb::DB::Open(options, db_path, &db_raw);
        
        watzlet_service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), 0, 3, 5, std::vector<std::string>{"127.0.0.1:50071"}, 1);
        watzlet_service->SetLeaderForTests(true);
        
        grpc::ServerBuilder b;
        b.AddListeningPort("127.0.0.1:50072", grpc::InsecureServerCredentials());
        b.RegisterService(watzlet_service.get());
        watzlet_server = b.BuildAndStart();
        watzlet_db_path = db_path;

        // Register Watzlet with Watzmann
        {
            grpc::CallbackServerContext ctx;
            RegisterWatzletRequest req;
            req.set_shard_id(0);
            req.set_watzlet_id(0);
            req.set_grpc_address("127.0.0.1:50072");
            req.set_is_leader(true);
            req.set_task_uuid("test-watzlet-0");
            RegisterWatzletResponse resp;
            watzmann_service->RegisterWatzlet(&ctx, &req, &resp);
        }

        // Setup 1 Watzup
        GlobalConfig global_config;
        global_config.set_prefix_len(3);
        auto* cluster = global_config.add_clusters();
        // ClusterConfig::watzmann is a repeated field of WatzmannConfig
        auto* wm_cfg = cluster->add_watzmann();
        wm_cfg->mutable_rpc()->set_port(50071);
        wm_cfg->set_hostname("127.0.0.1");
        
        watzup_service = std::make_unique<WatzupProxyImpl>(0, global_config);
        watzup_service->SetWatzletStub(0, "slimbook:0", Watzlet::NewStub(grpc::CreateChannel("127.0.0.1:50072", grpc::InsecureChannelCredentials())));
        grpc::ServerBuilder zb;
        zb.AddListeningPort("127.0.0.1:50073", grpc::InsecureServerCredentials());
        zb.RegisterService(watzup_service.get());
        watzup_server = zb.BuildAndStart();
    }

    void TearDown() override {
        if (watzup_server) watzup_server->Shutdown();
        if (watzlet_server) watzlet_server->Shutdown();
        if (watzmann_server) watzmann_server->Shutdown();
        std::filesystem::remove_all(watzlet_db_path);
    }

    std::unique_ptr<WatzmannServiceImpl> watzmann_service;
    std::unique_ptr<grpc::Server> watzmann_server;
    std::unique_ptr<WatzletServiceImpl> watzlet_service;
    std::unique_ptr<grpc::Server> watzlet_server;
    std::unique_ptr<WatzupProxyImpl> watzup_service;
    std::unique_ptr<grpc::Server> watzup_server;
    std::string watzlet_db_path;
};

/**
 * @brief Verifies that Watzlet correctly isolates data between different tables.
 *
 * This test puts the same key into two different tables ("TableA" and "TableB")
 * and verifies that retrieving the key from each table returns the value 
 * specifically stored in that table, and that the default table remains empty.
 */
TEST_F(TableIntegrationTest, WatzletTableIsolation) {
    auto channel = grpc::CreateChannel("127.0.0.1:50072", grpc::InsecureChannelCredentials());
    auto stub = Watzlet::NewStub(channel);

    std::string key = "aaa:key1";
    // We want a key that definitely maps to shard 0.
    // If num_shards = 5, then hash("aaa") % 5 should be 0.
    // std::hash<std::string>{}("aaa") % 5 = ?
    // Let's find one.
    auto find_key_for_shard0 = [&]() {
        std::string prefix = "aaa";
        while (true) {
            size_t h = std::hash<std::string>{}(prefix);
            if ((h % 5) == 0) return prefix;
            if (++prefix[2] > 'z') {
                prefix[2] = 'a';
                if (++prefix[1] > 'z') {
                    prefix[1] = 'a';
                    if (++prefix[0] > 'z') break;
                }
            }
        }
        return std::string("aaa");
    };
    key = find_key_for_shard0() + ":key1";

    // Put into Table A
    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_table("TableA");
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
        req.set_table("TableB");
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
        req.set_table("TableA");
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
        req.set_table("TableB");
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
 *
 * This test ensures that when a table name is provided, Watzup uses the table-augmented
 * key for shard calculation and correctly routes the request to the appropriate Watzlet.
 */
TEST_F(TableIntegrationTest, WatzupTableAwareRouting) {
    auto channel = grpc::CreateChannel("127.0.0.1:50073", grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);

    // Shard calculation: IsCorrectShard(key, table)
    // uses hash(table.empty() ? key : table + ":" + key)
    
    auto find_key_for_shard0 = [&]() {
        std::string prefix = "aaa";
        while (true) {
            size_t h = std::hash<std::string>{}(prefix);
            if ((h % 5) == 0) return prefix;
            if (++prefix[2] > 'z') {
                prefix[2] = 'a';
                if (++prefix[1] > 'z') {
                    prefix[1] = 'a';
                    if (++prefix[0] > 'z') break;
                }
            }
        }
        return std::string("aaa");
    };

    std::string prefix0 = find_key_for_shard0();
    std::string keyA = prefix0 + ":keyA";
    std::string keyB = prefix0 + ":keyB";
    
    ASSERT_FALSE(keyA.empty());
    ASSERT_FALSE(keyB.empty());

    // Put via Watzup
    {
        grpc::ClientContext ctx;
        PutRequest req;
        req.set_table("TableA");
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
        req.set_table("TableB");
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
        req.set_table("TableA");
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
        req.set_table("TableB");
        req.set_key(keyB);
        GetResponse resp;
        auto status = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value().content(), "valB");
    }
}

} // namespace watzdb
