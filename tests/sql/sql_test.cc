#include <gtest/gtest.h>
#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"
#include "tests/integration/test_utils.h"
#include "absl/log/log.h"
#include <thread>
#include <set>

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


// ---------------------------------------------------------------------------
// Sequence tests
// ---------------------------------------------------------------------------

class SqlSequenceTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 1;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_dir = "/tmp/watzdb_seq_test_" +
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto channel = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        stub = WatzupProxy::NewStub(channel);
    }
    void TearDown() override {
        stub.reset();
        cluster->Stop();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    SqlQueryResponse ExecSql(const std::string& sql) {
        SqlQueryRequest req;
        req.set_sql(sql);
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        stub->SqlQuery(&ctx, req, &resp);
        return resp;
    }
    std::unique_ptr<InProcessCluster> cluster;
    std::unique_ptr<WatzupProxy::Stub> stub;
};

TEST_F(SqlSequenceTest, CreateSequenceAndUseInInsert) {
    // Create a sequence starting at 1
    {
        auto resp = ExecSql("CREATE SEQUENCE emp_id_seq START WITH 1 INCREMENT BY 1");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    // Create a table whose PK uses the sequence
    {
        auto resp = ExecSql(
            "CREATE TABLE employees ("
            "  id   INT64 PRIMARY KEY DEFAULT NEXTVAL(emp_id_seq),"
            "  name TEXT,"
            "  dept TEXT"
            ")");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    // Insert rows without specifying the PK – sequence should auto-generate it
    {
        auto resp = ExecSql("INSERT INTO employees (name, dept) VALUES ('Alice', 'Engineering')");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql("INSERT INTO employees (name, dept) VALUES ('Bob', 'Marketing')");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql("INSERT INTO employees (name, dept) VALUES ('Carol', 'Sales')");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    // Select all rows – should get 3 rows
    {
        auto resp = ExecSql("SELECT id, name, dept FROM employees");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        ASSERT_EQ(resp.rows_size(), 3) << "Expected 3 rows after 3 inserts";
        // Collect generated IDs – they must be distinct
        std::set<std::string> ids;
        for (int i = 0; i < resp.rows_size(); ++i)
            ids.insert(resp.rows(i).values(0).content());
        EXPECT_EQ(ids.size(), 3u) << "All generated PKs must be distinct";
    }
}

TEST_F(SqlSequenceTest, SequenceStartWith) {
    // Sequence starting at 1000
    {
        auto resp = ExecSql("CREATE SEQUENCE order_seq START WITH 1000 INCREMENT BY 1");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql(
            "CREATE TABLE orders ("
            "  order_id INT64 PRIMARY KEY DEFAULT NEXTVAL(order_seq),"
            "  product  TEXT"
            ")");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql("INSERT INTO orders (product) VALUES ('Laptop')");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql("SELECT order_id FROM orders");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        ASSERT_EQ(resp.rows_size(), 1);
        const std::string& raw = resp.rows(0).values(0).content();
        int64_t pk = 0;
        if (raw.size() == 8) memcpy(&pk, raw.data(), 8);
        else pk = std::stoll(raw);
        EXPECT_GE(pk, 1000) << "PK should be >= 1000 (sequence start)";
    }
}

TEST_F(SqlSequenceTest, ExplicitPkOverridesSequence) {
    // When the PK is explicitly provided, the sequence should NOT be used
    {
        auto resp = ExecSql("CREATE SEQUENCE items_seq START WITH 1 INCREMENT BY 1");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql(
            "CREATE TABLE items ("
            "  item_id INT64 PRIMARY KEY DEFAULT NEXTVAL(items_seq),"
            "  label   TEXT"
            ")");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    // Insert with explicit PK = 42
    {
        auto resp = ExecSql("INSERT INTO items (item_id, label) VALUES (42, 'Widget')");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    }
    {
        auto resp = ExecSql("SELECT item_id FROM items");
        ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
        ASSERT_EQ(resp.rows_size(), 1);
        const std::string& raw = resp.rows(0).values(0).content();
        int64_t pk = 0;
        if (raw.size() == 8) memcpy(&pk, raw.data(), 8);
        else pk = std::stoll(raw);
        EXPECT_EQ(pk, 42);
    }
}

/**
 * @brief Integration tests for the departments table joining with employees.
 *
 * departments(id PK, name, location, budget, headcount) joins with
 * employees(id PK, name, dept, salary, active) on employees.dept = departments.name.
 */
class SqlDepartmentsJoinTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 2;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_port = 53000;
        options.base_dir = "/tmp/watzdb_sql_dept_join_test_" +
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        s_cluster = std::make_unique<InProcessCluster>(options);
        s_cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto channel = grpc::CreateChannel(s_cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        s_stub = WatzupProxy::NewStub(channel);

        // Create departments table (no sequence — explicit PKs for simplicity)
        ExecSqlStatic("CREATE TABLE depts (dept_id INT32 PRIMARY KEY, name TEXT, location TEXT, budget INT64)");
        ExecSqlStatic("INSERT INTO depts (dept_id, name, location, budget) VALUES (1, 'Engineering', 'San Francisco', 5000000)");
        ExecSqlStatic("INSERT INTO depts (dept_id, name, location, budget) VALUES (2, 'Sales', 'New York', 3000000)");
        ExecSqlStatic("INSERT INTO depts (dept_id, name, location, budget) VALUES (3, 'Marketing', 'Austin', 2000000)");
        // dept_id=4 has no employees — used for outer join tests
        ExecSqlStatic("INSERT INTO depts (dept_id, name, location, budget) VALUES (4, 'Legal', 'Chicago', 1500000)");

        // Create employees table joining on dept name
        ExecSqlStatic("CREATE TABLE emps (emp_id INT32 PRIMARY KEY, emp_name TEXT, dept TEXT, salary INT64)");
        ExecSqlStatic("INSERT INTO emps (emp_id, emp_name, dept, salary) VALUES (1, 'Alice', 'Engineering', 120000)");
        ExecSqlStatic("INSERT INTO emps (emp_id, emp_name, dept, salary) VALUES (2, 'Bob', 'Engineering', 110000)");
        ExecSqlStatic("INSERT INTO emps (emp_id, emp_name, dept, salary) VALUES (3, 'Carol', 'Sales', 95000)");
        ExecSqlStatic("INSERT INTO emps (emp_id, emp_name, dept, salary) VALUES (4, 'Dave', 'Marketing', 85000)");
        // emp_id=5 is in 'HR' which has no matching dept row — used for outer join
        ExecSqlStatic("INSERT INTO emps (emp_id, emp_name, dept, salary) VALUES (5, 'Eve', 'HR', 75000)");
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

    SqlQueryResponse ExecSql(const std::string& sql) { return ExecSqlStatic(sql); }

    static std::unique_ptr<InProcessCluster> s_cluster;
    static std::unique_ptr<WatzupProxy::Stub> s_stub;
};

std::unique_ptr<InProcessCluster> SqlDepartmentsJoinTest::s_cluster;
std::unique_ptr<WatzupProxy::Stub> SqlDepartmentsJoinTest::s_stub;

TEST_F(SqlDepartmentsJoinTest, InnerJoinEmployeesWithDepartments) {
    // INNER JOIN: only employees whose dept matches a departments.name row.
    // Eve (HR) has no matching dept -> excluded. Legal has no employees -> excluded.
    auto resp = ExecSql(
        "SELECT emps.emp_name, emps.dept, depts.location "
        "FROM emps INNER JOIN depts ON emps.dept = depts.name");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 4) << "INNER JOIN should return 4 matched employees";

    std::multiset<std::string> names;
    for (int i = 0; i < resp.rows_size(); ++i)
        names.insert(resp.rows(i).values(0).content());
    EXPECT_EQ(names.count("Alice"), 1u);
    EXPECT_EQ(names.count("Bob"), 1u);
    EXPECT_EQ(names.count("Carol"), 1u);
    EXPECT_EQ(names.count("Dave"), 1u);
    EXPECT_EQ(names.count("Eve"), 0u);
}

TEST_F(SqlDepartmentsJoinTest, LeftJoinEmployeesWithDepartments) {
    // LEFT JOIN: all employees, with dept info where available.
    // Eve (HR) has no matching dept -> location is NULL/empty.
    auto resp = ExecSql(
        "SELECT emps.emp_name, depts.location "
        "FROM emps LEFT JOIN depts ON emps.dept = depts.name");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 5) << "LEFT JOIN should return all 5 employees";

    int matched = 0, unmatched = 0;
    for (int i = 0; i < resp.rows_size(); ++i) {
        if (resp.rows(i).values(1).content().empty()) ++unmatched;
        else ++matched;
    }
    EXPECT_EQ(matched, 4);
    EXPECT_EQ(unmatched, 1);
}

TEST_F(SqlDepartmentsJoinTest, SelectStarJoinDepartmentsEmployees) {
    // SELECT * should return columns from both tables.
    auto resp = ExecSql(
        "SELECT * FROM emps INNER JOIN depts ON emps.dept = depts.name");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    // emps has 4 cols, depts has 4 cols -> 8 output columns
    EXPECT_EQ(resp.columns_size(), 8);
    EXPECT_EQ(resp.rows_size(), 4);
}

/**
 * @brief Tests for aggregation functions, ORDER BY, GROUP BY, LIMIT,
 *        string functions, and regex/LIKE conditions.
 */
class SqlAdvancedTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 2;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_port = 54000;
        options.base_dir = "/tmp/watzdb_sql_advanced_test_" +
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        s_cluster = std::make_unique<InProcessCluster>(options);
        s_cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto channel = grpc::CreateChannel(s_cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        s_stub = WatzupProxy::NewStub(channel);

        ExecSqlStatic("CREATE TABLE scores (id INT32 PRIMARY KEY, player TEXT, score INT32, dept TEXT)");
        ExecSqlStatic("INSERT INTO scores (id, player, score, dept) VALUES (1, 'Alice', 90, 'A')");
        ExecSqlStatic("INSERT INTO scores (id, player, score, dept) VALUES (2, 'Bob', 70, 'B')");
        ExecSqlStatic("INSERT INTO scores (id, player, score, dept) VALUES (3, 'Carol', 85, 'A')");
        ExecSqlStatic("INSERT INTO scores (id, player, score, dept) VALUES (4, 'Dave', 60, 'B')");
        ExecSqlStatic("INSERT INTO scores (id, player, score, dept) VALUES (5, 'Eve', 95, 'A')");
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

    SqlQueryResponse ExecSql(const std::string& sql) { return ExecSqlStatic(sql); }

    static int64_t GetInt64(const Value& v) {
        if (v.content_type() == Value::INT64 && v.content().size() == 8) {
            int64_t x; memcpy(&x, v.content().data(), 8); return x;
        }
        if (v.content_type() == Value::INT32 && v.content().size() == 4) {
            int32_t x; memcpy(&x, v.content().data(), 4); return x;
        }
        try { return std::stoll(v.content()); } catch (...) { return 0; }
    }

    static double GetDouble(const Value& v) {
        if (v.content_type() == Value::DOUBLE && v.content().size() == 8) {
            double x; memcpy(&x, v.content().data(), 8); return x;
        }
        try { return std::stod(v.content()); } catch (...) { return 0; }
    }

    static std::unique_ptr<InProcessCluster> s_cluster;
    static std::unique_ptr<WatzupProxy::Stub> s_stub;
};

std::unique_ptr<InProcessCluster> SqlAdvancedTest::s_cluster;
std::unique_ptr<WatzupProxy::Stub> SqlAdvancedTest::s_stub;

TEST_F(SqlAdvancedTest, CountStar) {
    auto resp = ExecSql("SELECT COUNT(*) FROM scores");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(GetInt64(resp.rows(0).values(0)), 5);
}

TEST_F(SqlAdvancedTest, AvgScore) {
    auto resp = ExecSql("SELECT AVG(score) FROM scores");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    // (90+70+85+60+95)/5 = 80
    EXPECT_NEAR(GetDouble(resp.rows(0).values(0)), 80.0, 0.01);
}

TEST_F(SqlAdvancedTest, FirstAndLast) {
    // ORDER BY id ASC so FIRST=Alice, LAST=Eve
    auto resp = ExecSql("SELECT FIRST(player), LAST(player) FROM scores");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    // FIRST and LAST depend on scan order; just verify non-empty
    EXPECT_FALSE(resp.rows(0).values(0).content().empty());
    EXPECT_FALSE(resp.rows(0).values(1).content().empty());
}

TEST_F(SqlAdvancedTest, Limit) {
    auto resp = ExecSql("SELECT * FROM scores LIMIT 2");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    EXPECT_EQ(resp.rows_size(), 2);
}

TEST_F(SqlAdvancedTest, OrderByScoreDesc) {
    auto resp = ExecSql("SELECT player, score FROM scores ORDER BY score DESC LIMIT 3");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 3);
    // Top 3 scores: 95, 90, 85
    double prev = 1e9;
    for (int i = 0; i < resp.rows_size(); i++) {
        double s = GetDouble(resp.rows(i).values(1));
        EXPECT_LE(s, prev);
        prev = s;
    }
    EXPECT_EQ(resp.rows(0).values(0).content(), "Eve");
}

TEST_F(SqlAdvancedTest, GroupByDept) {
    auto resp = ExecSql("SELECT dept, COUNT(*) FROM scores GROUP BY dept");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 2);
    // dept A: 3 rows, dept B: 2 rows
    std::map<std::string, int64_t> counts;
    for (int i = 0; i < resp.rows_size(); i++)
        counts[resp.rows(i).values(0).content()] = GetInt64(resp.rows(i).values(1));
    EXPECT_EQ(counts["A"], 3);
    EXPECT_EQ(counts["B"], 2);
}

TEST_F(SqlAdvancedTest, LikeCondition) {
    // Players whose name starts with 'A' or 'E'
    auto resp = ExecSql("SELECT player FROM scores WHERE player LIKE 'A%'");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content(), "Alice");
}

TEST_F(SqlAdvancedTest, RegexpCondition) {
    // Players whose name matches regex ^[AB]
    auto resp = ExecSql("SELECT player FROM scores WHERE player REGEXP '^[AB]'");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 2);
    std::set<std::string> names;
    for (int i = 0; i < resp.rows_size(); i++) names.insert(resp.rows(i).values(0).content());
    EXPECT_EQ(names.count("Alice"), 1u);
    EXPECT_EQ(names.count("Bob"), 1u);
}

TEST_F(SqlAdvancedTest, UpperFunction) {
    auto resp = ExecSql("SELECT UPPER(player) FROM scores WHERE id = 1");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content(), "ALICE");
}

TEST_F(SqlAdvancedTest, ConcatFunction) {
    auto resp = ExecSql("SELECT CONCAT(player, dept) FROM scores WHERE id = 1");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content(), "AliceA");
}

TEST_F(SqlAdvancedTest, SubstrFunction) {
    auto resp = ExecSql("SELECT SUBSTR(player, 0, 3) FROM scores WHERE id = 1");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content(), "Ali");
}

// ---------------------------------------------------------------------------
// SqlConcurrentSequenceTest: verifies that concurrent INSERTs using a
// sequence-generated primary key produce unique PKs (regression test for
// the bulk-import duplicate-PK bug).
// ---------------------------------------------------------------------------
class SqlConcurrentSequenceTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_shards = 2;
        options.watzlets_per_shard = 1;
        options.use_raft = false;
        options.base_dir = "/tmp/watzdb_concurrent_seq_test_" +
                           std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        auto channel = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0),
                                           grpc::InsecureChannelCredentials());
        stub = WatzupProxy::NewStub(channel);
    }

    void TearDown() override {
        stub.reset();
        cluster->Stop();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    SqlQueryResponse ExecSql(const std::string& sql) {
        SqlQueryRequest req;
        req.set_sql(sql);
        SqlQueryResponse resp;
        grpc::ClientContext ctx;
        auto status = stub->SqlQuery(&ctx, req, &resp);
        if (!status.ok()) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message(status.error_message());
        }
        return resp;
    }

    std::unique_ptr<InProcessCluster> cluster;
    std::unique_ptr<WatzupProxy::Stub> stub;
};

// Regression test: 50 concurrent threads each insert one row using a
// sequence-generated PK.  All 50 rows must be visible after the inserts
// and every PK must be unique.
TEST_F(SqlConcurrentSequenceTest, ConcurrentInsertsProduceUniquePKs) {
    // Setup: create sequence and table
    {
        auto r = ExecSql("CREATE SEQUENCE items_id_seq START WITH 1 INCREMENT BY 1");
        ASSERT_EQ(r.status().code(), Status::OK) << r.status().message();
    }
    {
        auto r = ExecSql("CREATE TABLE items (id INT64 PRIMARY KEY DEFAULT NEXTVAL(items_id_seq), name TEXT)");
        ASSERT_EQ(r.status().code(), Status::OK) << r.status().message();
    }

    const int kNumThreads = 50;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};

    // Each thread creates its own stub to avoid sharing a single gRPC channel
    // context — this exercises concurrent server-side handling.
    for (int i = 0; i < kNumThreads; ++i) {
        threads.emplace_back([&, i]() {
            auto ch = grpc::CreateChannel(cluster->GetWatzupAddress(0, 0),
                                          grpc::InsecureChannelCredentials());
            auto s = WatzupProxy::NewStub(ch);
            SqlQueryRequest req;
            req.set_sql("INSERT INTO items (name) VALUES ('item_" + std::to_string(i) + "')");
            SqlQueryResponse resp;
            grpc::ClientContext ctx;
            auto status = s->SqlQuery(&ctx, req, &resp);
            if (!status.ok() || resp.status().code() != Status::OK) {
                LOG(ERROR) << "Thread " << i << " insert failed: " << resp.status().message();
                failures.fetch_add(1);
            }
        });
    }
    for (auto& t : threads) t.join();

    ASSERT_EQ(failures.load(), 0) << "Some concurrent inserts failed";

    // All rows must be present and PKs must be unique
    auto resp = ExecSql("SELECT * FROM items");
    ASSERT_EQ(resp.status().code(), Status::OK) << resp.status().message();
    ASSERT_EQ(resp.rows_size(), kNumThreads)
        << "Expected " << kNumThreads << " rows but got " << resp.rows_size()
        << " — duplicate PKs likely caused rows to overwrite each other";

    std::set<int64_t> seen_pks;
    for (int i = 0; i < resp.rows_size(); ++i) {
        const auto& v = resp.rows(i).values(0);
        int64_t pk = 0;
        if (v.content_type() == Value::INT64 && v.content().size() == 8) {
            memcpy(&pk, v.content().data(), 8);
        } else {
            try { pk = std::stoll(v.content()); } catch (...) {}
        }
        EXPECT_TRUE(seen_pks.insert(pk).second)
            << "Duplicate PK " << pk << " found at row " << i;
    }
    EXPECT_EQ(seen_pks.size(), static_cast<size_t>(kNumThreads))
        << "Not all PKs are unique";
}

} // namespace watzdb
