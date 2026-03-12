/**
 * @file sql_parser_test.cc
 * @brief Unit tests for the SQL parser and engine (independent of service infrastructure).
 *
 * Tests cover:
 * - SqlParser: parsing of CREATE TABLE, INSERT INTO, SELECT statements
 * - SqlEngine: CREATE TABLE, INSERT, SELECT with and without WHERE clause,
 *   using an in-memory IStorageBackend mock.
 */
#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <map>
#include <string>
#include "services/common/sql/SqlParser.h"
#include "services/common/sql/SqlEngine.h"

namespace watzdb {
namespace sql {
namespace {

// ---------------------------------------------------------------------------
// In-memory IStorageBackend for unit testing
// ---------------------------------------------------------------------------

/**
 * @brief Simple in-memory storage backend for testing SqlEngine without gRPC.
 *
 * Stores values in a nested map: column_family -> key -> Value.
 * Scan iterates all keys in the column family within the given range and
 * applies the condition filter via SqlEngine::MatchesCondition.
 */
class InMemoryBackend : public IStorageBackend {
public:
    void Get(const GetRequest& req, GetResponse& resp) override {
        const std::string& cf = req.column_family().empty() ? "" : req.column_family();
        auto cf_it = store_.find(cf);
        if (cf_it != store_.end()) {
            auto it = cf_it->second.find(req.key());
            if (it != cf_it->second.end()) {
                *resp.mutable_value() = it->second;
                resp.mutable_status()->set_code(Status::OK);
                return;
            }
        }
        resp.mutable_status()->set_code(Status::NOT_FOUND);
    }

    void Put(const PutRequest& req, PutResponse& resp) override {
        store_[req.column_family()][req.key()] = req.value();
        resp.mutable_status()->set_code(Status::OK);
    }

    bool Scan(const ScanRequest& req, int32_t limit,
              std::vector<std::pair<std::string, Value>>& out_kvs,
              std::string* status_out,
              std::vector<std::string>* contributing_tasks = nullptr) override {
        auto cf_it = store_.find(req.column_family());
        if (cf_it == store_.end()) {
            if (status_out) *status_out = "OK (no results)";
            return true;
        }
        for (const auto& kv : cf_it->second) {
            if (!req.start_key().empty() && kv.first < req.start_key()) continue;
            if (!req.end_key().empty() && kv.first >= req.end_key()) continue;
            if (!SqlEngine::MatchesCondition(kv.second, &req)) continue;
            out_kvs.emplace_back(kv.first, kv.second);
            if (limit > 0 && (int)out_kvs.size() >= limit) break;
        }
        if (status_out) *status_out = "OK";
        return true;
    }

private:
    // store_[column_family][key] = Value
    std::map<std::string, std::map<std::string, Value>> store_;
};

// ---------------------------------------------------------------------------
// SqlParser tests
// ---------------------------------------------------------------------------

TEST(SqlParserTest, ParseCreateTable) {
    SqlStatement stmt = SqlParser::Parse(
        "CREATE TABLE users (id INT32 PRIMARY KEY, name TEXT, age INT32)");
    ASSERT_TRUE(stmt.has_create_table());
    const auto& ct = stmt.create_table();
    EXPECT_EQ(ct.table_name(), "users");
    ASSERT_EQ(ct.columns_size(), 3);
    EXPECT_EQ(ct.columns(0).name(), "id");
    EXPECT_EQ(ct.columns(0).type(), Value::INT32);
    EXPECT_TRUE(ct.columns(0).is_primary_key());
    EXPECT_EQ(ct.columns(1).name(), "name");
    EXPECT_EQ(ct.columns(1).type(), Value::TEXT);
    EXPECT_FALSE(ct.columns(1).is_primary_key());
    EXPECT_EQ(ct.columns(2).name(), "age");
    EXPECT_EQ(ct.columns(2).type(), Value::INT32);
}

TEST(SqlParserTest, ParseInsert) {
    SqlStatement stmt = SqlParser::Parse(
        "INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)");
    ASSERT_TRUE(stmt.has_insert());
    const auto& ins = stmt.insert();
    EXPECT_EQ(ins.table_name(), "users");
    ASSERT_EQ(ins.columns_size(), 3);
    EXPECT_EQ(ins.columns(0), "id");
    EXPECT_EQ(ins.columns(1), "name");
    EXPECT_EQ(ins.columns(2), "age");
    ASSERT_EQ(ins.values_size(), 3);
    EXPECT_EQ(ins.values(0).content(), "1");
    EXPECT_EQ(ins.values(1).content(), "Alice");
    EXPECT_EQ(ins.values(2).content(), "30");
}

TEST(SqlParserTest, ParseSelectStar) {
    SqlStatement stmt = SqlParser::Parse("SELECT * FROM users");
    ASSERT_TRUE(stmt.has_select());
    const auto& sel = stmt.select();
    EXPECT_EQ(sel.table_name(), "users");
    ASSERT_EQ(sel.columns_size(), 1);
    EXPECT_EQ(sel.columns(0), "*");
    EXPECT_FALSE(sel.has_where_clause());
}

TEST(SqlParserTest, ParseSelectWithWhere) {
    SqlStatement stmt = SqlParser::Parse("SELECT name FROM users WHERE id = 1");
    ASSERT_TRUE(stmt.has_select());
    const auto& sel = stmt.select();
    EXPECT_EQ(sel.table_name(), "users");
    ASSERT_EQ(sel.columns_size(), 1);
    EXPECT_EQ(sel.columns(0), "name");
    ASSERT_TRUE(sel.has_where_clause());
    const auto& where = sel.where_clause();
    ASSERT_TRUE(where.has_binary_op());
    EXPECT_EQ(where.binary_op().op(), BinaryExpression::EQ);
    EXPECT_EQ(where.binary_op().left().column_name(), "id");
    EXPECT_EQ(where.binary_op().right().literal().content(), "1");
}

TEST(SqlParserTest, ParseSelectMultipleColumns) {
    SqlStatement stmt = SqlParser::Parse("SELECT name, age FROM users WHERE age = 25");
    ASSERT_TRUE(stmt.has_select());
    const auto& sel = stmt.select();
    ASSERT_EQ(sel.columns_size(), 2);
    EXPECT_EQ(sel.columns(0), "name");
    EXPECT_EQ(sel.columns(1), "age");
    EXPECT_EQ(sel.where_clause().binary_op().left().column_name(), "age");
    EXPECT_EQ(sel.where_clause().binary_op().right().literal().content(), "25");
}

TEST(SqlParserTest, ParseInvalidReturnsEmpty) {
    SqlStatement stmt = SqlParser::Parse("GARBAGE INPUT");
    EXPECT_FALSE(stmt.has_create_table());
    EXPECT_FALSE(stmt.has_insert());
    EXPECT_FALSE(stmt.has_select());
}

TEST(SqlParserTest, ParseInsertWithSemicolon) {
    SqlStatement stmt = SqlParser::Parse(
        "INSERT INTO users (id, name) VALUES (1, 'Alice');");
    ASSERT_TRUE(stmt.has_insert());
    EXPECT_EQ(stmt.insert().table_name(), "users");
}

TEST(SqlParserTest, ParseSelectWithSemicolon) {
    SqlStatement stmt = SqlParser::Parse("SELECT * FROM users;");
    ASSERT_TRUE(stmt.has_select());
    EXPECT_EQ(stmt.select().table_name(), "users");
}

TEST(SqlParserTest, ParseCreateWithSemicolon) {
    SqlStatement stmt = SqlParser::Parse(
        "CREATE TABLE users (id INT32 PRIMARY KEY, name TEXT);");
    ASSERT_TRUE(stmt.has_create_table());
    EXPECT_EQ(stmt.create_table().table_name(), "users");
}

// ---------------------------------------------------------------------------
// SqlEngine tests (using InMemoryBackend)
// ---------------------------------------------------------------------------

class SqlEngineTest : public ::testing::Test {
protected:
    InMemoryBackend backend;
    SqlEngine engine{&backend};
};

TEST_F(SqlEngineTest, CreateTable) {
    auto resp = engine.Execute(
        "CREATE TABLE items (id INT32 PRIMARY KEY, label TEXT)");
    EXPECT_EQ(resp.status().code(), Status::OK);
}

TEST_F(SqlEngineTest, InsertAndSelectAll) {
    engine.Execute("CREATE TABLE items (id INT32 PRIMARY KEY, label TEXT)");
    engine.Execute("INSERT INTO items (id, label) VALUES (1, 'foo')");
    engine.Execute("INSERT INTO items (id, label) VALUES (2, 'bar')");

    auto resp = engine.Execute("SELECT * FROM items");
    EXPECT_EQ(resp.status().code(), Status::OK);
    EXPECT_EQ(resp.columns_size(), 2);
    EXPECT_EQ(resp.rows_size(), 2);
}

TEST_F(SqlEngineTest, SelectWithPKWhere) {
    engine.Execute("CREATE TABLE items (id INT32 PRIMARY KEY, label TEXT)");
    engine.Execute("INSERT INTO items (id, label) VALUES (1, 'foo')");
    engine.Execute("INSERT INTO items (id, label) VALUES (2, 'bar')");

    auto resp = engine.Execute("SELECT label FROM items WHERE id = 1");
    EXPECT_EQ(resp.status().code(), Status::OK);
    ASSERT_EQ(resp.rows_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content(), "foo");
}

TEST_F(SqlEngineTest, SelectWithNonPKWhere) {
    engine.Execute("CREATE TABLE items (id INT32 PRIMARY KEY, label TEXT)");
    engine.Execute("INSERT INTO items (id, label) VALUES (1, 'foo')");
    engine.Execute("INSERT INTO items (id, label) VALUES (2, 'bar')");

    auto resp = engine.Execute("SELECT id FROM items WHERE label = 'bar'");
    EXPECT_EQ(resp.status().code(), Status::OK);
    ASSERT_EQ(resp.rows_size(), 1);
}

TEST_F(SqlEngineTest, InsertIntoUnknownTableFails) {
    auto resp = engine.Execute("INSERT INTO ghost (id) VALUES (1)");
    EXPECT_EQ(resp.status().code(), Status::INTERNAL_ERROR);
}

TEST_F(SqlEngineTest, SelectFromUnknownTableFails) {
    auto resp = engine.Execute("SELECT * FROM ghost");
    EXPECT_EQ(resp.status().code(), Status::INTERNAL_ERROR);
}

TEST_F(SqlEngineTest, Int32ValuesEncodedCorrectly) {
    engine.Execute("CREATE TABLE t (id INT32 PRIMARY KEY, val INT32)");
    engine.Execute("INSERT INTO t (id, val) VALUES (42, 100)");

    auto resp = engine.Execute("SELECT val FROM t WHERE id = 42");
    ASSERT_EQ(resp.rows_size(), 1);
    ASSERT_EQ(resp.rows(0).values_size(), 1);
    EXPECT_EQ(resp.rows(0).values(0).content_type(), Value::INT32);
    int32_t v = 0;
    memcpy(&v, resp.rows(0).values(0).content().data(), 4);
    EXPECT_EQ(v, 100);
}

TEST_F(SqlEngineTest, MatchesConditionNoCondition) {
    ScanRequest req;
    Value val;
    val.set_content_type(Value::TEXT);
    val.set_content("hello");
    EXPECT_TRUE(SqlEngine::MatchesCondition(val, &req));
}

TEST_F(SqlEngineTest, MatchesConditionEQ) {
    ScanRequest req;
    req.mutable_condition()->set_op(SqlCondition::EQ);
    req.mutable_condition()->mutable_value()->set_content_type(Value::TEXT);
    req.mutable_condition()->mutable_value()->set_content("hello");

    Value match;
    match.set_content_type(Value::TEXT);
    match.set_content("hello");
    EXPECT_TRUE(SqlEngine::MatchesCondition(match, &req));

    Value no_match;
    no_match.set_content_type(Value::TEXT);
    no_match.set_content("world");
    EXPECT_FALSE(SqlEngine::MatchesCondition(no_match, &req));
}

TEST(SqlParserTest, ParseInsertWithBooleanLiteral) {
    auto stmt = SqlParser::Parse(
        "INSERT INTO users (id, active) VALUES (1, true)");
    ASSERT_TRUE(stmt.has_insert());
    ASSERT_EQ(stmt.insert().values_size(), 2);
    EXPECT_EQ(stmt.insert().values(1).content(), "true");
    EXPECT_EQ(stmt.insert().values(1).content_type(), Value::BOOLEAN);
}

TEST(SqlParserTest, ParseInsertWithFalseLiteral) {
    auto stmt = SqlParser::Parse(
        "INSERT INTO users (id, active) VALUES (2, false)");
    ASSERT_TRUE(stmt.has_insert());
    ASSERT_EQ(stmt.insert().values_size(), 2);
    EXPECT_EQ(stmt.insert().values(1).content(), "false");
    EXPECT_EQ(stmt.insert().values(1).content_type(), Value::BOOLEAN);
}

TEST(SqlParserTest, ParseMultipleStatements) {
    auto stmts = SqlParser::ParseMultiple(
        "CREATE TABLE t (id INT64 PRIMARY KEY); INSERT INTO t (id) VALUES (1); SELECT * FROM t");
    ASSERT_EQ(stmts.size(), 3u);
    EXPECT_TRUE(stmts[0].has_create_table());
    EXPECT_TRUE(stmts[1].has_insert());
    EXPECT_TRUE(stmts[2].has_select());
}

TEST(SqlParserTest, ParseMultipleStatementsWithTrailingSemicolon) {
    auto stmts = SqlParser::ParseMultiple(
        "INSERT INTO t (id) VALUES (1); INSERT INTO t (id) VALUES (2);");
    ASSERT_EQ(stmts.size(), 2u);
    EXPECT_TRUE(stmts[0].has_insert());
    EXPECT_TRUE(stmts[1].has_insert());
}

} // namespace
} // namespace sql
} // namespace watzdb
