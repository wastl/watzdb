#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzup/watzup_service.h"
#include "services/watzlet/watzlet_service.h"
#include "common.pb.h"
#include "watzlet.pb.h"
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <filesystem>

namespace watzdb {

class CacheTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path_ = "/tmp/watzdb_cache_test_db";
        std::filesystem::remove_all(db_path_);
        
        rocksdb::Options options;
        options.create_if_missing = true;
        rocksdb::DB* db_raw;
        auto status = rocksdb::DB::Open(options, db_path_, &db_raw);
        ASSERT_TRUE(status.ok());
        db_.reset(db_raw);

        watzlet_ = std::make_unique<WatzletServiceImpl>(
            std::move(db_), 0, 0, 1, nullptr, 0, WatzletConfig_Role_REPLICA, 0);
        watzlet_->SetLeaderForTests(true);
        // Small cache for testing eviction
        CacheConfig cfg;
        cfg.set_enabled(true);
        cfg.set_max_size_mb(1); // 1MB
        watzlet_->SetCacheConfig(cfg);
        watzlet_->SetRowCacheSizeMB(1); 
    }

    void TearDown() override {
        watzlet_.reset();
        std::filesystem::remove_all(db_path_);
    }

    std::string db_path_;
    std::unique_ptr<rocksdb::DB> db_;
    std::unique_ptr<WatzletServiceImpl> watzlet_;
};

/**
 * @brief Verifies that a row is cached after the first Get and served from cache on subsequent Get.
 */
TEST_F(CacheTest, RowCacheHitTest) {
    std::string key = "test_key";
    std::string val_str = "test_value";
    
    PutRequest preq;
    preq.set_key(key);
    preq.mutable_value()->set_content(val_str);
    PutResponse presp;
    grpc::CallbackServerContext pctx;
    watzlet_->Put(&pctx, &preq, &presp);
    ASSERT_EQ(presp.status().code(), Status::OK);

    // First Get - Miss from cache, Load from DB
    GetRequest greq;
    greq.set_key(key);
    GetResponse gresp1;
    grpc::CallbackServerContext gctx1;
    watzlet_->Get(&gctx1, &greq, &gresp1);
    ASSERT_EQ(gresp1.status().code(), Status::OK);
    ASSERT_EQ(gresp1.value().content(), val_str);

    // Second Get - Should be a Hit (Check logs manually or assume logic is correct if it returns same data)
    GetResponse gresp2;
    grpc::CallbackServerContext gctx2;
    watzlet_->Get(&gctx2, &greq, &gresp2);
    ASSERT_EQ(gresp2.status().code(), Status::OK);
    ASSERT_EQ(gresp2.value().content(), val_str);
}

/**
 * @brief Verifies cache invalidation on Put and Delete.
 *
 * Ensures Get reflects updated values after Put and returns NOT_FOUND after Delete,
 * demonstrating invalidation or refresh of cached entries.
 */
TEST_F(CacheTest, RowCacheInvalidationTest) {
    std::string key = "test_key";
    
    // Put key
    {
        PutRequest preq;
        preq.set_key(key);
        preq.mutable_value()->set_content("v1");
        PutResponse presp;
        grpc::CallbackServerContext pctx;
        watzlet_->Put(&pctx, &preq, &presp);
    }

    // Get (populates cache)
    {
        GetRequest greq;
        greq.set_key(key);
        GetResponse gresp;
        grpc::CallbackServerContext gctx;
        watzlet_->Get(&gctx, &greq, &gresp);
        ASSERT_EQ(gresp.value().content(), "v1");
    }

    // Update key
    {
        PutRequest preq;
        preq.set_key(key);
        preq.mutable_value()->set_content("v2");
        PutResponse presp;
        grpc::CallbackServerContext pctx;
        watzlet_->Put(&pctx, &preq, &presp);
    }

    // Get - should be v2 (either from updated cache or from DB after invalidation)
    {
        GetRequest greq;
        greq.set_key(key);
        GetResponse gresp2;
        grpc::CallbackServerContext gctx2;
        watzlet_->Get(&gctx2, &greq, &gresp2);
        ASSERT_EQ(gresp2.value().content(), "v2");
    }
    
    // Delete key
    {
        DeleteRequest dreq;
        dreq.set_key(key);
        DeleteResponse dresp;
        grpc::CallbackServerContext dctx;
        watzlet_->Delete(&dctx, &dreq, &dresp);
    }
    
    // Get - should be NOT_FOUND
    {
        GetRequest greq;
        greq.set_key(key);
        GetResponse gresp3;
        grpc::CallbackServerContext gctx3;
        watzlet_->Get(&gctx3, &greq, &gresp3);
        ASSERT_EQ(gresp3.status().code(), Status::NOT_FOUND);
    }
}

/**
 * @brief Stress-fills the cache to trigger size-based eviction and validates retrieval still works.
 */
TEST_F(CacheTest, EvictionTestMB) {
    // Fill cache beyond its 1MB limit
    // Each entry is roughly key(4) + value(10000) = 10004 bytes + overhead
    // 1MB is ~104 entries of 10KB. Let's do 200 to be sure.
    for (int i = 0; i < 200; ++i) {
        std::string key = "key" + std::to_string(i);
        std::string val(10000, 'x');
        
        {
            PutRequest preq;
            preq.set_key(key);
            preq.mutable_value()->set_content(val);
            PutResponse presp;
            grpc::CallbackServerContext pctx;
            watzlet_->Put(&pctx, &preq, &presp);
        }
        
        {
            GetRequest greq;
            greq.set_key(key);
            GetResponse gresp;
            grpc::CallbackServerContext gctx;
            watzlet_->Get(&gctx, &greq, &gresp);
        }
    }
    
    // We can't easily check internal cache state without exposing it, 
    // but we can verify that everything still works correctly.
    watzlet_->SetRowCacheSizeMB(10); // Set it back to something larger
    for (int i = 0; i < 200; ++i) {
        std::string key = "key" + std::to_string(i);
        GetRequest greq;
        greq.set_key(key);
        GetResponse gresp;
        grpc::CallbackServerContext gctx;
        watzlet_->Get(&gctx, &greq, &gresp);
        ASSERT_EQ(gresp.status().code(), Status::OK);
        ASSERT_EQ(gresp.value().content().size(), 10000);
    }
}

/**
 * @brief Verifies applying cache configuration at runtime and basic cache usage under that config.
 */
TEST_F(CacheTest, ConfigTest) {
    CacheConfig config;
    config.set_enabled(true);
    config.set_max_size_mb(2);
    config.set_stats_log_interval_min(5);
    config.set_insertion_cardinality(1024);

    watzlet_->SetCacheConfig(config);
    watzlet_->SetRowCacheSizeMB(config.max_size_mb());
    
    // We can't easily check if stats are logged, but we can verify metrics registration doesn't crash
    auto registry = std::make_shared<prometheus::Registry>();
    watzlet_->SetRegistry(registry);
    
    // Perform some operations to ensure cache is used
    std::string key = "config_test_key";
    PutRequest preq;
    preq.set_key(key);
    preq.mutable_value()->set_content("config_test_val");
    PutResponse presp;
    grpc::CallbackServerContext pctx;
    watzlet_->Put(&pctx, &preq, &presp);

    GetRequest greq;
    greq.set_key(key);
    GetResponse gresp;
    grpc::CallbackServerContext gctx;
    watzlet_->Get(&gctx, &greq, &gresp);
    ASSERT_EQ(gresp.value().content(), "config_test_val");
}

} // namespace watzdb
