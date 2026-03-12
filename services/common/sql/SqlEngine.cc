/**
 * @file SqlEngine.cc
 * @brief Implementation of the unified WatzDB SQL engine.
 */
#include "SqlEngine.h"
#include "SqlParser.h"
#include <absl/log/log.h>
#include <cstring>

namespace watzdb {
namespace sql {

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

SqlQueryResponse SqlEngine::Execute(const std::string& sql_query) {
    SqlQueryResponse response;
    SqlStatement stmt = SqlParser::Parse(sql_query);

    if (stmt.has_create_table()) {
        return ExecuteCreateTable(stmt.create_table());
    } else if (stmt.has_insert()) {
        return ExecuteInsert(stmt.insert());
    } else if (stmt.has_select()) {
        return ExecuteSelect(stmt.select());
    }

    response.mutable_status()->set_code(Status::INTERNAL_ERROR);
    response.mutable_status()->set_message("Unsupported or invalid SQL statement");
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
        resp.mutable_status()->set_message("Primary key value missing");
        return resp;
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

SqlQueryResponse SqlEngine::ExecuteSelect(const SelectStatement& stmt) {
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
    if (backend_->Scan(sreq, 1000, kvs, &status_text)) {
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

} // namespace sql
} // namespace watzdb
