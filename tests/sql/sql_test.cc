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
        stub.reset();
        cluster->Stop();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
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

/**
 * @brief Integration test for SQL queries across a 5-shard distributed cluster.
 *
 * Verifies that SELECT * correctly fans out to all shard leaders and returns
 * rows stored on different shards, and that contributing_tasks is populated.
 */
class SqlDistributedTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 5;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_port = 51000;
        options.base_dir = "/tmp/watzdb_sql_dist_test_" +
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(3));
        auto channel = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        stub = WatzupProxy::NewStub(channel);
    }
    void TearDown() override {
        stub.reset();
        cluster->Stop();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    std::unique_ptr<InProcessCluster> cluster;
    std::unique_ptr<WatzupProxy::Stub> stub;

    SqlQueryResponse ExecSql(const std::string& sql) {
        SqlQueryRequest req;
        req.set_sql(sql);
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto s = stub->SqlQuery(&ctx, req, &resp);
        EXPECT_TRUE(s.ok()) << s.error_message();
        return resp;
    }
};

TEST_F(SqlDistributedTest, DistributedInsertAndSelectAll) {
    // Create table
    {
        auto resp = ExecSql("CREATE TABLE products (id INT32 PRIMARY KEY, name TEXT, price INT32)");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    // Insert 10 rows — they will be distributed across 5 shards by key hash
    const int N = 10;
    for (int i = 1; i <= N; ++i) {
        std::string sql = "INSERT INTO products (id, name, price) VALUES (" +
            std::to_string(i) + ", 'item" + std::to_string(i) + "', " +
            std::to_string(i * 10) + ")";
        auto resp = ExecSql(sql);
        ASSERT_EQ(resp.status().code(), Status::OK) << "INSERT " << i << " failed: " << resp.status().message();
    }
    // SELECT * should return all 10 rows from all shards
    {
        auto resp = ExecSql("SELECT * FROM products");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        EXPECT_EQ(resp.columns_size(), 3);
        EXPECT_EQ(resp.rows_size(), N) << "Expected " << N << " rows but got " << resp.rows_size();
        // contributing_tasks should be non-empty (multiple shards contributed)
        EXPECT_GT(resp.contributing_tasks_size(), 0)
            << "Expected contributing_tasks to be populated";
        LOG(INFO) << "SqlDistributedTest: contributing_tasks count=" << resp.contributing_tasks_size();
        for (const auto& t : resp.contributing_tasks())
            LOG(INFO) << "  contributing: " << t;
    }
    // SELECT with WHERE on non-PK should filter correctly across shards
    {
        auto resp = ExecSql("SELECT name FROM products WHERE price = 50");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        ASSERT_EQ(resp.rows_size(), 1) << "Expected 1 row for price=50";
        EXPECT_EQ(resp.rows(0).values(0).content(), "item5");
    }
    // SELECT with WHERE on PK should return exactly 1 row
    {
        auto resp = ExecSql("SELECT name, price FROM products WHERE id = 3");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        ASSERT_EQ(resp.rows_size(), 1) << "Expected 1 row for id=3";
        EXPECT_EQ(resp.rows(0).values(0).content(), "item3");
    }
}
/**
 * @brief Integration tests for SQL JOIN support (INNER, LEFT, RIGHT).
 *
 * Uses a 2-shard in-process cluster. Tests inner join, left outer join,
 * right outer join, and join with WHERE filter.
 */
class SqlJoinTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 2;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_port = 52000;
        options.base_dir = "/tmp/watzdb_sql_join_test_" +
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        s_cluster = std::make_unique<InProcessCluster>(options);
        s_cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto channel = grpc::CreateChannel(s_cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        s_stub = WatzupProxy::NewStub(channel);

        // Create and populate tables once for all tests in this suite.
        // users(id PK, name), orders(order_id PK, user_id, amount)
        ExecSqlStatic("CREATE TABLE users (id INT32 PRIMARY KEY, name TEXT)");
        ExecSqlStatic("INSERT INTO users (id, name) VALUES (1, 'Alice')");
        ExecSqlStatic("INSERT INTO users (id, name) VALUES (2, 'Bob')");
        ExecSqlStatic("INSERT INTO users (id, name) VALUES (3, 'Carol')");

        ExecSqlStatic("CREATE TABLE orders (order_id INT32 PRIMARY KEY, user_id INT32, amount INT32)");
        ExecSqlStatic("INSERT INTO orders (order_id, user_id, amount) VALUES (10, 1, 100)");
        ExecSqlStatic("INSERT INTO orders (order_id, user_id, amount) VALUES (11, 1, 200)");
        ExecSqlStatic("INSERT INTO orders (order_id, user_id, amount) VALUES (12, 2, 150)");
        // order 13 has user_id=99 (no matching user) — used for outer join tests
        ExecSqlStatic("INSERT INTO orders (order_id, user_id, amount) VALUES (13, 99, 50)");
    }

    static void TearDownTestSuite() {
        s_stub.reset();
        s_cluster->Stop();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        s_cluster.reset();
    }

    static SqlQueryResponse ExecSqlStatic(const std::string& sql) {
        SqlQueryRequest req;
        req.set_sql(sql);
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        s_stub->SqlQuery(&ctx, req, &resp);
        return resp;
    }

    SqlQueryResponse ExecSql(const std::string& sql) {
        return ExecSqlStatic(sql);
    }

    static std::unique_ptr<InProcessCluster> s_cluster;
    static std::unique_ptr<WatzupProxy::Stub> s_stub;
};

std::unique_ptr<InProcessCluster> SqlJoinTest::s_cluster;
std::unique_ptr<WatzupProxy::Stub> SqlJoinTest::s_stub;

TEST_F(SqlJoinTest, InnerJoin) {
    // INNER JOIN: only rows where orders.user_id = users.id
    // Expected: 3 matched orders (10,11 -> Alice; 12 -> Bob). Order 13 excluded.
    auto resp = ExecSql(
        "SELECT orders.order_id, orders.amount, users.name "
        "FROM orders INNER JOIN users ON orders.user_id = users.id");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 3) << "INNER JOIN should return 3 rows";

    // Collect names from result
    std::multiset<std::string> names;
    for (int i = 0; i < resp.rows_size(); ++i)
        names.insert(resp.rows(i).values(2).content());
    EXPECT_EQ(names.count("Alice"), 2u);
    EXPECT_EQ(names.count("Bob"), 1u);
    EXPECT_EQ(names.count("Carol"), 0u);
}

TEST_F(SqlJoinTest, InnerJoinSelectStar) {
    // SELECT * with INNER JOIN should return columns from both tables.
    auto resp = ExecSql(
        "SELECT * FROM orders INNER JOIN users ON orders.user_id = users.id");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    // orders has 3 cols, users has 2 cols -> 5 output columns
    EXPECT_EQ(resp.columns_size(), 5);
    EXPECT_EQ(resp.rows_size(), 3);
}

TEST_F(SqlJoinTest, LeftOuterJoin) {
    // LEFT JOIN: all orders, with user name where available.
    // Order 13 (user_id=99) has no matching user -> name column is NULL/empty.
    auto resp = ExecSql(
        "SELECT orders.order_id, users.name "
        "FROM orders LEFT JOIN users ON orders.user_id = users.id");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 4) << "LEFT JOIN should return all 4 orders";

    // Count rows where name is non-empty (matched) vs empty (unmatched)
    int matched = 0, unmatched = 0;
    for (int i = 0; i < resp.rows_size(); ++i) {
        if (resp.rows(i).values(1).content().empty()) ++unmatched;
        else ++matched;
    }
    EXPECT_EQ(matched, 3);
    EXPECT_EQ(unmatched, 1);
}

TEST_F(SqlJoinTest, RightOuterJoin) {
    // RIGHT JOIN: all users, with order data where available.
    // Carol (id=3) has no orders -> order columns are NULL/empty.
    auto resp = ExecSql(
        "SELECT users.name, orders.amount "
        "FROM orders RIGHT JOIN users ON orders.user_id = users.id");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    // Alice has 2 orders, Bob has 1, Carol has 0 (unmatched) -> 4 rows total
    EXPECT_EQ(resp.rows_size(), 4) << "RIGHT JOIN should return 4 rows";

    std::multiset<std::string> names;
    for (int i = 0; i < resp.rows_size(); ++i)
        names.insert(resp.rows(i).values(0).content());
    EXPECT_EQ(names.count("Alice"), 2u);
    EXPECT_EQ(names.count("Bob"), 1u);
    EXPECT_EQ(names.count("Carol"), 1u);
}

TEST_F(SqlJoinTest, InnerJoinWithWhereFilter) {
    // INNER JOIN with WHERE on left table column
    auto resp = ExecSql(
        "SELECT orders.order_id, users.name "
        "FROM orders INNER JOIN users ON orders.user_id = users.id "
        "WHERE orders.amount = 100");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(1).content(), "Alice");
}

} // namespace watzdb
