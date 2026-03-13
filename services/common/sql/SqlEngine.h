/**
 * @file SqlEngine.h
 * @brief Unified SQL engine for WatzDB.
 *
 * Provides the @ref watzdb::sql::IStorageBackend interface and the
 * @ref watzdb::sql::SqlEngine class that implements SQL execution logic
 * (CREATE TABLE, INSERT, SELECT) independently of the underlying service
 * (watzup or watzlet).
 *
 * Services implement IStorageBackend to provide storage operations, and
 * pass an instance to SqlEngine. This allows the same SQL logic to be
 * reused in both watzup (coordinator) and watzlet (storage node) contexts.
 */
#ifndef WATZDB_SQL_ENGINE_H
#define WATZDB_SQL_ENGINE_H
#include <string>
#include <vector>
#include <map>
#include <atomic>
#include <chrono>
#include <mutex>
#include <unordered_map>
#include <functional>
#include <optional>
#include "sql.pb.h"
#include "services/common/raft/distributed_lock.h"
#include "common.pb.h"
#include "watzup.pb.h"

namespace watzdb {
namespace sql {

/**
 * @brief Abstract storage backend interface for the SQL engine.
 *
 * Implementations provide key-value storage operations over named column
 * families. The SQL engine uses this interface to read and write data
 * without depending on a specific service implementation.
 */
class IStorageBackend {
public:
    virtual ~IStorageBackend() = default;

    /**
     * @brief Retrieve a single value by key from a column family.
     * @param req  The get request (key + column_family).
     * @param resp The get response (value + status).
     */
    virtual void Get(const GetRequest& req, GetResponse& resp) = 0;

    /**
     * @brief Store a single value by key in a column family.
     * @param req  The put request (key + value + column_family).
     * @param resp The put response (status).
     */
    virtual void Put(const PutRequest& req, PutResponse& resp) = 0;

    /**
     * @brief Scan a range of keys in a column family and collect results.
     *
     * The full ScanRequest is forwarded so that conditions (e.g. WHERE
     * clause pushdown) are applied by the storage layer.
     *
     * @param req        The scan request (start_key, end_key, column_family,
     *                   condition, limit).
     * @param limit      Maximum number of results to return.
     * @param out_kvs    Output vector of (key, Value) pairs.
     * @param status_out Optional pointer to receive a status message.
     * @return True if the scan succeeded, false otherwise.
     */
    virtual bool Scan(const ScanRequest& req, int32_t limit,
                      std::vector<std::pair<std::string, Value>>& out_kvs,
                      std::string* status_out,
                      std::vector<std::string>* contributing_tasks = nullptr) = 0;
};

/**
 * @brief SQL execution engine for WatzDB.
 *
 * Parses and executes SQL statements (CREATE TABLE, INSERT INTO, SELECT)
 * using an @ref IStorageBackend for all storage operations. Table schemas
 * are stored as serialized proto messages under reserved keys prefixed
 * with `_schema:`.
 *
 * Column data is stored in RocksDB column families named
 * `<table>:<column>`, with the primary key as the RocksDB key.
 *
 * This class is used by both the watzup proxy service (coordinator) and
 * can be used for local filtering in watzlet (storage node).
 */

/**
 * @brief Statistics collected by the SQL engine.
 *
 * Thread-safe counters updated on every Execute() call.
 */
struct SqlStats {
    std::atomic<uint64_t> total_queries{0};       ///< Total number of SQL queries executed.
    std::atomic<uint64_t> create_table_count{0};  ///< Number of CREATE TABLE statements.
    std::atomic<uint64_t> insert_count{0};        ///< Number of INSERT statements.
    std::atomic<uint64_t> select_count{0};        ///< Number of SELECT statements.
    std::atomic<uint64_t> total_rows_returned{0}; ///< Total rows returned by SELECT queries.
    std::atomic<uint64_t> total_rows_inserted{0}; ///< Total rows inserted by INSERT queries.
    std::atomic<uint64_t> error_count{0};         ///< Number of queries that returned an error.

    /// @brief Last query latency in milliseconds (stored as integer microseconds for atomicity).
    std::atomic<uint64_t> last_latency_us{0};
    /// @brief Last SQL query string executed.
    mutable std::mutex last_query_mutex;
    std::string last_query;
    std::string last_status;
};

class SqlEngine {
public:
    /**
     * @brief Construct an SqlEngine with the given storage backend.
     * @param backend Non-owning pointer to the storage backend. Must outlive
     *                this SqlEngine instance.
     */
    explicit SqlEngine(IStorageBackend* backend) : backend_(backend) {}

    /**
     * @brief Access the statistics collected by this engine.
     * @return Reference to the SqlStats struct.
     */
    const SqlStats& Stats() const { return stats_; }

    /**
     * @brief Set a distributed lock manager (e.g. Raft-based WatzupRaftNode).
     *
     * When set, NextSequenceValue and ExecuteInsert acquire a distributed lock
     * before performing their read-modify-write operations, ensuring mutual
     * exclusion across all watzup instances in the cluster.
     *
     * @param lock_manager Non-owning pointer to the lock manager. Must outlive
     *                     this SqlEngine instance.
     */
    void SetLockManager(raft::DistributedLockManager* lock_manager) {
        lock_manager_ = lock_manager;
    }

    /**
     * @brief Parse and execute an SQL query string.
     * @param sql_query The SQL string to execute.
     * @return An SqlQueryResponse with status and (for SELECT) result rows.
     */
    SqlQueryResponse Execute(const std::string& sql_query,
                             std::vector<std::string>* contributing_tasks = nullptr);

    /**
     * @brief Check whether a stored value matches the condition in a ScanRequest.
     *
     * Used by the watzlet scan path to filter values during iteration.
     * Prefers the binary-encoded @c condition field over the AST-based
     * @c sql_ast field for type-safe comparison.
     *
     * @param val The stored value to test.
     * @param req The scan request containing the condition.
     * @return True if the value matches (or no condition is set).
     */
    static bool MatchesCondition(const Value& val, const ScanRequest* req);

private:
    /// @brief Retrieve a table schema from the storage backend.
    TableSchema GetTableSchema(const std::string& table_name);

    /// @brief Persist a table schema to the storage backend.
    void SaveTableSchema(const TableSchema& schema);

    /// @brief Retrieve a sequence schema from the storage backend.
    SequenceSchema GetSequenceSchema(const std::string& seq_name);

    /// @brief Persist a sequence schema to the storage backend.
    void SaveSequenceSchema(const SequenceSchema& schema);

    /// @brief Advance a sequence and return its next value (-1 if not found).
    int64_t NextSequenceValue(const std::string& seq_name);

    /// @brief Execute a CREATE SEQUENCE statement.
    SqlQueryResponse ExecuteCreateSequence(const CreateSequenceStatement& stmt);

    /// @brief Execute a CREATE TABLE statement.
    SqlQueryResponse ExecuteCreateTable(const CreateTableStatement& stmt);

    /// @brief Execute an INSERT INTO statement.
    SqlQueryResponse ExecuteInsert(const InsertStatement& stmt);
    SqlQueryResponse ExecuteInsertWithSchema(const InsertStatement& stmt, const TableSchema& schema);

    /// @brief Execute a SELECT statement.
    SqlQueryResponse ExecuteSelect(const SelectStatement& stmt,
                                   std::vector<std::string>* contributing_tasks = nullptr);

    /// @brief Execute a SELECT with JOIN using a hash join strategy.
    SqlQueryResponse ExecuteJoin(const SelectStatement& stmt,
                                 std::vector<std::string>* contributing_tasks = nullptr);

    /**
     * @brief Evaluate an Expression AST against a stored value.
     * @param val  The stored value.
     * @param expr The expression to evaluate.
     * @return True if the expression evaluates to true for this value.
     */
    static bool EvaluateExpression(const Value& val, const Expression& expr);

    /**
     * @brief Compare two Values for equality (type and content must match).
     * @param v1 First value.
     * @param v2 Second value.
     * @return True if both values have the same type and binary content.
     */
    static bool ValuesEqual(const Value& v1, const Value& v2);

    /**
     * @brief Binary-encode a raw string value according to the given column type.
     * @param raw_val  The raw string representation of the value.
     * @param col_type The target column type.
     * @param out      The Value to populate with encoded content.
     */
    static void EncodeValue(const std::string& raw_val,
                            Value::ContentType col_type,
                            Value& out);

    IStorageBackend* backend_;
    /// @brief Statistics accumulated over the lifetime of this engine.
    mutable SqlStats stats_;
    /// @brief Per-sequence mutex to serialize NextSequenceValue read-modify-write (single-instance fallback).
    mutable std::mutex sequence_map_mu_;
    mutable std::unordered_map<std::string, std::shared_ptr<std::mutex>> sequence_mutexes_;
    /// @brief Per-table mutex to serialize INSERT operations (single-instance fallback).
    mutable std::mutex table_map_mu_;
    mutable std::unordered_map<std::string, std::shared_ptr<std::mutex>> table_mutexes_;
    /// @brief Optional distributed lock manager (overrides local mutex path when set).
    raft::DistributedLockManager* lock_manager_{nullptr};
};

} // namespace sql
} // namespace watzdb

#endif // WATZDB_SQL_ENGINE_H
