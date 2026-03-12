/**
 * @file SqlEngine.cc
 * @brief Implementation of the unified WatzDB SQL engine.
 */
#include "SqlEngine.h"
#include "SqlParser.h"
#include <absl/log/log.h>
#include <cstring>
#include <unordered_map>
#include <unordered_set>

namespace watzdb {
namespace sql {

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

SqlQueryResponse SqlEngine::Execute(const std::string& sql_query,
                                     std::vector<std::string>* contributing_tasks) {
    auto t0 = std::chrono::steady_clock::now();
    stats_.total_queries.fetch_add(1);
    {
        std::lock_guard<std::mutex> lk(stats_.last_query_mutex);
        stats_.last_query = sql_query;
    }

    SqlQueryResponse response;
    auto stmts = SqlParser::ParseMultiple(sql_query);
    if (stmts.empty()) {
        response.mutable_status()->set_code(Status::INTERNAL_ERROR);
        response.mutable_status()->set_message("Unsupported or invalid SQL statement");
    }
    for (const auto& stmt : stmts) {
        if (stmt.has_create_table()) {
            response = ExecuteCreateTable(stmt.create_table());
            stats_.create_table_count.fetch_add(1);
        } else if (stmt.has_insert()) {
            response = ExecuteInsert(stmt.insert());
            stats_.insert_count.fetch_add(1);
            if (response.status().code() == Status::OK)
                stats_.total_rows_inserted.fetch_add(1);
        } else if (stmt.has_select()) {
            if (stmt.select().has_join_clause())
                response = ExecuteJoin(stmt.select(), contributing_tasks);
            else
                response = ExecuteSelect(stmt.select(), contributing_tasks);
            stats_.select_count.fetch_add(1);
            stats_.total_rows_returned.fetch_add(response.rows_size());
        } else {
            response.mutable_status()->set_code(Status::INTERNAL_ERROR);
            response.mutable_status()->set_message("Unsupported or invalid SQL statement");
        }
        if (response.status().code() != Status::OK) break;
    }

    if (response.status().code() != Status::OK)
        stats_.error_count.fetch_add(1);

    auto t1 = std::chrono::steady_clock::now();
    uint64_t us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    stats_.last_latency_us.store(us);
    {
        std::lock_guard<std::mutex> lk(stats_.last_query_mutex);
        stats_.last_status = response.status().message().empty()
            ? (response.status().code() == Status::OK ? "OK" : "ERROR")
            : response.status().message();
    }
    return response;
}

// ---------------------------------------------------------------------------
// Static helpers
// ---------------------------------------------------------------------------

void SqlEngine::EncodeValue(const std::string& raw_val,
                            Value::ContentType col_type,
                            Value& out) {
    out.set_content_type(col_type);
    if (col_type == Value::INT32) {
        int32_t iv = std::stoi(raw_val);
        std::string bin(4, '\0');
        memcpy(&bin[0], &iv, 4);
        out.set_content(bin);
    } else if (col_type == Value::INT64) {
        int64_t iv = std::stoll(raw_val);
        std::string bin(8, '\0');
        memcpy(&bin[0], &iv, 8);
        out.set_content(bin);
    } else {
        out.set_content(raw_val);
    }
}

bool SqlEngine::ValuesEqual(const Value& v1, const Value& v2) {
    if (v1.content_type() != v2.content_type()) return false;
    return v1.content() == v2.content();
}

bool SqlEngine::EvaluateExpression(const Value& val, const Expression& expr) {
    if (expr.has_binary_op()) {
        const auto& bin = expr.binary_op();
        if (bin.op() == BinaryExpression::EQ && bin.right().has_literal()) {
            return ValuesEqual(val, bin.right().literal());
        }
    }
    return true;
}

bool SqlEngine::MatchesCondition(const Value& val, const ScanRequest* req) {
    // Prefer binary-encoded condition field for type-safe comparison.
    if (req->condition().op() != SqlCondition::NONE) {
        return ValuesEqual(val, req->condition().value());
    }
    // Fall back to AST-based evaluation if sql_ast is set.
    if (!req->sql_ast().empty()) {
        Expression expr;
        if (expr.ParseFromString(req->sql_ast())) {
            return EvaluateExpression(val, expr);
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// Schema helpers
// ---------------------------------------------------------------------------

TableSchema SqlEngine::GetTableSchema(const std::string& table_name) {
    GetRequest req;
    req.set_key("_schema:" + table_name);
    GetResponse resp;
    backend_->Get(req, resp);

    TableSchema schema;
    if (resp.status().code() == Status::OK) {
        schema.ParseFromString(resp.value().content());
    }
    return schema;
}

void SqlEngine::SaveTableSchema(const TableSchema& schema) {
    PutRequest req;
    req.set_key("_schema:" + schema.name());
    schema.SerializeToString(req.mutable_value()->mutable_content());
    req.mutable_value()->set_content_type(Value::PROTO);
    PutResponse resp;
    backend_->Put(req, resp);
}

// ---------------------------------------------------------------------------
// Statement executors
// ---------------------------------------------------------------------------

SqlQueryResponse SqlEngine::ExecuteCreateTable(const CreateTableStatement& stmt) {
    TableSchema schema;
    schema.set_name(stmt.table_name());
    for (const auto& col : stmt.columns()) {
        *schema.add_columns() = col;
    }
    SaveTableSchema(schema);

    SqlQueryResponse resp;
    resp.mutable_status()->set_code(Status::OK);
    return resp;
}

SqlQueryResponse SqlEngine::ExecuteInsert(const InsertStatement& stmt) {
    SqlQueryResponse resp;
    TableSchema schema = GetTableSchema(stmt.table_name());
    if (schema.name().empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Table not found: " + stmt.table_name());
        return resp;
    }

    std::map<std::string, Value::ContentType> col_types;
    std::string pk_col_name;
    for (const auto& col : schema.columns()) {
        col_types[col.name()] = col.type();
        if (col.is_primary_key()) pk_col_name = col.name();
    }
    if (pk_col_name.empty() && schema.columns_size() > 0)
        pk_col_name = schema.columns(0).name();

    std::string pk_val;
    for (int i = 0; i < stmt.columns_size(); ++i) {
        if (stmt.columns(i) == pk_col_name) {
            pk_val = stmt.values(i).content();
            break;
        }
    }
    if (pk_val.empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Primary key value missing in INSERT");
        return resp;
    }
    // Validate column names and value types before writing anything
    for (int i = 0; i < stmt.columns_size(); ++i) {
        const std::string& col_name = stmt.columns(i);
        if (col_types.find(col_name) == col_types.end()) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message("Unknown column '" + col_name +
                "' in table '" + stmt.table_name() + "'");
            return resp;
        }
        Value::ContentType expected = col_types[col_name];
        const std::string& raw = stmt.values(i).content();
        if (expected == Value::INT32 || expected == Value::INT64) {
            try { std::stoll(raw); }
            catch (...) {
                resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
                resp.mutable_status()->set_message("Type error: column '" + col_name +
                    "' expects integer, got '" + raw + "'");
                return resp;
            }
        } else if (expected == Value::DOUBLE) {
            try { std::stod(raw); }
            catch (...) {
                resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
                resp.mutable_status()->set_message("Type error: column '" + col_name +
                    "' expects double, got '" + raw + "'");
                return resp;
            }
        } else if (expected == Value::BOOLEAN) {
            std::string lower = raw;
            std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
            if (lower != "true" && lower != "false" && lower != "1" && lower != "0") {
                resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
                resp.mutable_status()->set_message("Type error: column '" + col_name +
                    "' expects boolean (true/false/1/0), got '" + raw + "'");
                return resp;
            }
        }
    }
    for (int i = 0; i < stmt.columns_size(); ++i) {
        const std::string& col_name = stmt.columns(i);
        PutRequest preq;
        preq.set_column_family(stmt.table_name() + ":" + col_name);
        preq.set_key(pk_val);
        EncodeValue(stmt.values(i).content(), col_types[col_name], *preq.mutable_value());
        LOG(INFO) << "SqlEngine INSERT: col=" << col_name << " key=" << pk_val
                  << " type=" << preq.value().content_type();
        PutResponse presp;
        backend_->Put(preq, presp);
    }

    resp.mutable_status()->set_code(Status::OK);
    return resp;
}

SqlQueryResponse SqlEngine::ExecuteSelect(const SelectStatement& stmt,
                                           std::vector<std::string>* contributing_tasks) {
    SqlQueryResponse resp;
    TableSchema schema = GetTableSchema(stmt.table_name());
    if (schema.name().empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Table not found: " + stmt.table_name());
        return resp;
    }

    // Resolve requested columns (expand * to all columns).
    std::vector<std::string> requested_cols;
    if (stmt.columns_size() == 1 && stmt.columns(0) == "*") {
        for (const auto& col : schema.columns()) requested_cols.push_back(col.name());
    } else {
        for (const auto& c : stmt.columns()) requested_cols.push_back(c);
    }
    for (const auto& c : requested_cols) resp.add_columns(c);

    std::map<std::string, Value::ContentType> col_types;
    std::string pk_col_name;
    for (const auto& col : schema.columns()) {
        col_types[col.name()] = col.type();
        if (col.is_primary_key()) pk_col_name = col.name();
    }
    if (pk_col_name.empty() && schema.columns_size() > 0)
        pk_col_name = schema.columns(0).name();

    // Build scan request; default scans the PK column family.
    ScanRequest sreq;
    sreq.set_column_family(stmt.table_name() + ":" + pk_col_name);
    sreq.set_start_key("");
    sreq.set_end_key("");

    if (stmt.has_where_clause()) {
        const auto& where = stmt.where_clause();
        LOG(INFO) << "SqlEngine SELECT WHERE: " << where.ShortDebugString();
        if (where.has_binary_op() && where.binary_op().op() == BinaryExpression::EQ) {
            const std::string& col = where.binary_op().left().column_name();
            const std::string& val_str = where.binary_op().right().literal().content();
            if (col == pk_col_name) {
                // PK equality: use key range to target a single key.
                sreq.set_start_key(val_str);
                sreq.set_end_key(val_str + "\x01");
                LOG(INFO) << "SqlEngine SELECT: PK range scan for key=" << val_str;
            } else {
                // Non-PK: scan the column's family with a pushdown condition.
                sreq.set_column_family(stmt.table_name() + ":" + col);
                sreq.mutable_condition()->set_op(SqlCondition::EQ);
                EncodeValue(val_str, col_types[col], *sreq.mutable_condition()->mutable_value());
                LOG(INFO) << "SqlEngine SELECT: pushdown condition col=" << col
                          << " val=" << val_str;
            }
        }
    }

    std::vector<std::pair<std::string, Value>> kvs;
    std::string status_text;
    if (backend_->Scan(sreq, 1000, kvs, &status_text, contributing_tasks)) {
        for (const auto& kv : kvs) {
            auto* row = resp.add_rows();
            for (const auto& col : requested_cols) {
                GetRequest greq;
                greq.set_column_family(stmt.table_name() + ":" + col);
                greq.set_key(kv.first);
                GetResponse gresp;
                backend_->Get(greq, gresp);
                if (gresp.status().code() == Status::OK) {
                    *row->add_values() = gresp.value();
                } else {
                    row->add_values()->set_content_type(Value::BINARY);
                }
            }
        }
        resp.mutable_status()->set_code(Status::OK);
    } else {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message(status_text);
    }

    return resp;
}

// ---------------------------------------------------------------------------
// Hash Join executor
// ---------------------------------------------------------------------------

// Helper: strip "table." prefix from a qualified column name.
static std::string StripTablePrefix(const std::string& col) {
    auto dot = col.find('.');
    if (dot != std::string::npos) return col.substr(dot + 1);
    return col;
}

// Helper: extract table prefix from a qualified column name (or empty string).
static std::string ExtractTablePrefix(const std::string& col) {
    auto dot = col.find('.');
    if (dot != std::string::npos) return col.substr(0, dot);
    return "";
}

SqlQueryResponse SqlEngine::ExecuteJoin(const SelectStatement& stmt,
                                         std::vector<std::string>* contributing_tasks) {
    SqlQueryResponse resp;
    const auto& jc = stmt.join_clause();
    const std::string& left_table  = stmt.table_name();
    const std::string& right_table = jc.table_name();

    // Load schemas for both tables.
    TableSchema left_schema  = GetTableSchema(left_table);
    TableSchema right_schema = GetTableSchema(right_table);
    if (left_schema.name().empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Table not found: " + left_table);
        return resp;
    }
    if (right_schema.name().empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Table not found: " + right_table);
        return resp;
    }

    // Determine join key columns (strip table prefix).
    std::string left_join_col  = StripTablePrefix(jc.left_column());
    std::string right_join_col = StripTablePrefix(jc.right_column());

    // Ensure left_join_col belongs to left table and right_join_col to right table.
    // If the user wrote them in reverse order, swap.
    {
        std::string lp = ExtractTablePrefix(jc.left_column());
        if (!lp.empty() && lp == right_table) {
            std::swap(left_join_col, right_join_col);
        }
    }

    // Build column type maps.
    std::map<std::string, Value::ContentType> left_types, right_types;
    std::string left_pk, right_pk;
    for (const auto& col : left_schema.columns()) {
        left_types[col.name()] = col.type();
        if (col.is_primary_key()) left_pk = col.name();
    }
    if (left_pk.empty() && left_schema.columns_size() > 0)
        left_pk = left_schema.columns(0).name();
    for (const auto& col : right_schema.columns()) {
        right_types[col.name()] = col.type();
        if (col.is_primary_key()) right_pk = col.name();
    }
    if (right_pk.empty() && right_schema.columns_size() > 0)
        right_pk = right_schema.columns(0).name();

    // Resolve output columns.
    // Columns may be qualified (table.col) or plain (col).
    // "*" expands to all columns from both tables, prefixed with table name.
    std::vector<std::string> out_cols;       // display names
    std::vector<std::string> out_col_table;  // which table each col belongs to
    std::vector<std::string> out_col_plain;  // plain column name

    bool star = (stmt.columns_size() == 1 && stmt.columns(0) == "*");
    if (star) {
        for (const auto& col : left_schema.columns()) {
            out_cols.push_back(left_table + "." + col.name());
            out_col_table.push_back(left_table);
            out_col_plain.push_back(col.name());
        }
        for (const auto& col : right_schema.columns()) {
            out_cols.push_back(right_table + "." + col.name());
            out_col_table.push_back(right_table);
            out_col_plain.push_back(col.name());
        }
    } else {
        for (const auto& c : stmt.columns()) {
            std::string tbl = ExtractTablePrefix(c);
            std::string plain = StripTablePrefix(c);
            if (tbl.empty()) {
                // Infer table from schema.
                if (left_types.count(plain))       tbl = left_table;
                else if (right_types.count(plain)) tbl = right_table;
                else                               tbl = left_table;
            }
            out_cols.push_back(c);
            out_col_table.push_back(tbl);
            out_col_plain.push_back(plain);
        }
    }
    for (const auto& c : out_cols) resp.add_columns(c);

    // -----------------------------------------------------------------------
    // Hash Join: build phase — scan right table, hash by right_join_col value.
    // -----------------------------------------------------------------------
    // right_hash: join_key_content -> list of (pk_key, {col->Value}) rows
    using RowMap = std::map<std::string, Value>;
    std::unordered_map<std::string, std::vector<std::pair<std::string, RowMap>>> right_hash;

    {
        ScanRequest sreq;
        sreq.set_column_family(right_table + ":" + right_pk);
        sreq.set_start_key("");
        sreq.set_end_key("");
        std::vector<std::pair<std::string, Value>> kvs;
        std::string status_text;
        if (!backend_->Scan(sreq, 100000, kvs, &status_text, contributing_tasks)) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message("Scan failed on " + right_table + ": " + status_text);
            return resp;
        }
        for (const auto& kv : kvs) {
            const std::string& pk_val = kv.first;
            // Fetch the join key column value for this row.
            GetRequest greq;
            greq.set_column_family(right_table + ":" + right_join_col);
            greq.set_key(pk_val);
            GetResponse gresp;
            backend_->Get(greq, gresp);
            if (gresp.status().code() != Status::OK) continue;
            const std::string& join_key = gresp.value().content();

            // Fetch all needed right columns for this row.
            RowMap row_vals;
            for (const auto& col : right_schema.columns()) {
                GetRequest cr;
                cr.set_column_family(right_table + ":" + col.name());
                cr.set_key(pk_val);
                GetResponse cr_resp;
                backend_->Get(cr, cr_resp);
                if (cr_resp.status().code() == Status::OK)
                    row_vals[col.name()] = cr_resp.value();
            }
            right_hash[join_key].emplace_back(pk_val, std::move(row_vals));
        }
    }

    // -----------------------------------------------------------------------
    // Probe phase — scan left table, probe hash map.
    // -----------------------------------------------------------------------
    ScanRequest lreq;
    lreq.set_column_family(left_table + ":" + left_pk);
    lreq.set_start_key("");
    lreq.set_end_key("");

    // Push down WHERE on left table PK if applicable.
    if (stmt.has_where_clause()) {
        const auto& where = stmt.where_clause();
        if (where.has_binary_op() && where.binary_op().op() == BinaryExpression::EQ) {
            const std::string& wcol = StripTablePrefix(where.binary_op().left().column_name());
            const std::string& wval = where.binary_op().right().literal().content();
            std::string wtbl = ExtractTablePrefix(where.binary_op().left().column_name());
            bool is_left = wtbl.empty() ? left_types.count(wcol) > 0 : (wtbl == left_table);
            if (is_left && wcol == left_pk) {
                lreq.set_start_key(wval);
                lreq.set_end_key(wval + "\x01");
            }
        }
    }

    std::vector<std::pair<std::string, Value>> left_kvs;
    std::string left_status;
    if (!backend_->Scan(lreq, 100000, left_kvs, &left_status, contributing_tasks)) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Scan failed on " + left_table + ": " + left_status);
        return resp;
    }

    // Track which right-table PKs were matched (for RIGHT JOIN).
    std::unordered_set<std::string> matched_right_pks;

    for (const auto& lkv : left_kvs) {
        const std::string& left_pk_val = lkv.first;

        // Fetch left row columns.
        RowMap left_row;
        for (const auto& col : left_schema.columns()) {
            GetRequest cr;
            cr.set_column_family(left_table + ":" + col.name());
            cr.set_key(left_pk_val);
            GetResponse cr_resp;
            backend_->Get(cr, cr_resp);
            if (cr_resp.status().code() == Status::OK)
                left_row[col.name()] = cr_resp.value();
        }

        // Apply WHERE filter on left row (non-PK conditions).
        if (stmt.has_where_clause()) {
            const auto& where = stmt.where_clause();
            if (where.has_binary_op() && where.binary_op().op() == BinaryExpression::EQ) {
                const std::string& wcol = StripTablePrefix(where.binary_op().left().column_name());
                const std::string& wval = where.binary_op().right().literal().content();
                std::string wtbl = ExtractTablePrefix(where.binary_op().left().column_name());
                bool is_left = wtbl.empty() ? left_types.count(wcol) > 0 : (wtbl == left_table);
                if (is_left && wcol != left_pk) {
                    auto it = left_row.find(wcol);
                    if (it == left_row.end()) continue;
                    // Encode the WHERE value to match the stored binary format.
                    Value encoded;
                    EncodeValue(wval, left_types.at(wcol), encoded);
                    if (!ValuesEqual(it->second, encoded)) continue;
                }
            }
        }

        // Get the join key value from the left row.
        std::string join_key;
        if (left_join_col == left_pk) {
            join_key = left_pk_val;
        } else {
            auto it = left_row.find(left_join_col);
            if (it != left_row.end()) join_key = it->second.content();
        }

        auto hit = right_hash.find(join_key);
        if (hit != right_hash.end()) {
            for (const auto& right_entry : hit->second) {
                matched_right_pks.insert(right_entry.first);
                auto* row = resp.add_rows();
                for (size_t i = 0; i < out_col_table.size(); ++i) {
                    if (out_col_table[i] == left_table) {
                        auto it2 = left_row.find(out_col_plain[i]);
                        if (it2 != left_row.end()) *row->add_values() = it2->second;
                        else row->add_values()->set_content_type(Value::BINARY);
                    } else {
                        auto it2 = right_entry.second.find(out_col_plain[i]);
                        if (it2 != right_entry.second.end()) *row->add_values() = it2->second;
                        else row->add_values()->set_content_type(Value::BINARY);
                    }
                }
            }
        } else if (jc.join_type() == JoinClause::LEFT) {
            // LEFT JOIN: emit left row with NULLs for right columns.
            auto* row = resp.add_rows();
            for (size_t i = 0; i < out_col_table.size(); ++i) {
                if (out_col_table[i] == left_table) {
                    auto it2 = left_row.find(out_col_plain[i]);
                    if (it2 != left_row.end()) *row->add_values() = it2->second;
                    else row->add_values()->set_content_type(Value::BINARY);
                } else {
                    row->add_values()->set_content_type(Value::BINARY); // NULL
                }
            }
        }
    }

    // RIGHT JOIN: emit unmatched right rows with NULLs for left columns.
    if (jc.join_type() == JoinClause::RIGHT) {
        for (const auto& bucket : right_hash) {
            for (const auto& right_entry : bucket.second) {
                if (matched_right_pks.count(right_entry.first)) continue;
                auto* row = resp.add_rows();
                for (size_t i = 0; i < out_col_table.size(); ++i) {
                    if (out_col_table[i] == right_table) {
                        auto it2 = right_entry.second.find(out_col_plain[i]);
                        if (it2 != right_entry.second.end()) *row->add_values() = it2->second;
                        else row->add_values()->set_content_type(Value::BINARY);
                    } else {
                        row->add_values()->set_content_type(Value::BINARY); // NULL
                    }
                }
            }
        }
    }

    resp.mutable_status()->set_code(Status::OK);
    return resp;
}

} // namespace sql
} // namespace watzdb
