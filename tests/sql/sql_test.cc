#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include "tests/integration/test_utils.h"
#include "absl/log/log.h"

namespace watzdb {

class SqlTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 2;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_dir = "/tmp/watzdb_sql_test_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();

        std::this_thread::sleep_for(std::chrono::seconds(2));

        auto channel = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0), grpc::InsecureChannelCredentials());
        stub = WatzupProxy::NewStub(channel);
    }

    void TearDown() override {
        cluster->Stop();
    }

    std::unique_ptr<InProcessCluster> cluster;
    std::unique_ptr<WatzupProxy::Stub> stub;
};

TEST_F(SqlTest, BasicCreateInsertSelect) {
    // 1. Create Table
    {
        SqlQueryRequest req;
        req.set_sql("CREATE TABLE users (id INT32 PRIMARY KEY, name TEXT, age INT32)");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // 2. Insert Data
    {
        SqlQueryRequest req;
        req.set_sql("INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    {
        SqlQueryRequest req;
        req.set_sql("INSERT INTO users (id, name, age) VALUES (2, 'Bob', 25)");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // 3. Select All
    {
        SqlQueryRequest req;
        req.set_sql("SELECT * FROM users");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.columns_size(), 3);
        ASSERT_EQ(resp.rows_size(), 2);

        // Verify types and contents
        // ID should be INT32 binary
        ASSERT_EQ(resp.rows(0).values(0).content_type(), Value::INT32);
        int32_t id1;
        memcpy(&id1, resp.rows(0).values(0).content().data(), 4);
        ASSERT_EQ(id1, 1);
        ASSERT_EQ(resp.rows(0).values(1).content(), "Alice");
    }

    // 4. Select with WHERE on PK
    {
        SqlQueryRequest req;
        req.set_sql("SELECT name, age FROM users WHERE id = 1");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.rows_size(), 1);
        ASSERT_EQ(resp.rows(0).values(0).content(), "Alice");
    }

    // 5. Select with WHERE on non-PK (Pushdown)
    {
        SqlQueryRequest req;
        req.set_sql("SELECT name FROM users WHERE age = 25");
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.rows_size(), 1);
        ASSERT_EQ(resp.rows(0).values(0).content(), "Bob");
    }
}

} // namespace watzdb
