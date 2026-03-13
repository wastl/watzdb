/**
 * @file SqlEngine.cc
 * @brief Implementation of the unified WatzDB SQL engine.
 */
#include "SqlEngine.h"
#include "SqlParser.h"
#include <absl/log/log.h>
#include <absl/strings/str_format.h>
#include <absl/strings/ascii.h>
#include <cstring>
#include <cmath>
#include <regex>
#include <algorithm>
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
        } else if (stmt.has_create_sequence()) {
            response = ExecuteCreateSequence(stmt.create_sequence());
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
// Row-level helpers for post-processing
// ---------------------------------------------------------------------------

// Decode a stored Value to a human-readable string for comparisons/display.
static std::string DecodeValueToString(const Value& v) {
    if (v.content_type() == Value::INT32) {
        if (v.content().size() == 4) {
            int32_t iv; memcpy(&iv, v.content().data(), 4);
            return std::to_string(iv);
        }
        return v.content();
    }
    if (v.content_type() == Value::INT64) {
        if (v.content().size() == 8) {
            int64_t iv; memcpy(&iv, v.content().data(), 8);
            return std::to_string(iv);
        }
        return v.content();
    }
    if (v.content_type() == Value::DOUBLE) {
        if (v.content().size() == 8) {
            double dv; memcpy(&dv, v.content().data(), 8);
            return std::to_string(dv);
        }
        return v.content();
    }
    return v.content();
}

// Compare two Values numerically or lexicographically.
static int CompareValues(const Value& a, const Value& b) {
    if (a.content_type() == Value::INT32 || a.content_type() == Value::INT64 ||
        a.content_type() == Value::DOUBLE) {
        double da = std::stod(DecodeValueToString(a));
        double db = std::stod(DecodeValueToString(b));
        if (da < db) return -1;
        if (da > db) return 1;
        return 0;
    }
    return DecodeValueToString(a).compare(DecodeValueToString(b));
}

// Evaluate a full WHERE expression against a row (col_name -> Value map).
static bool EvaluateWhere(const Expression& expr,
                           const std::map<std::string, Value>& row) {
    if (expr.has_literal()) return true;

    if (expr.has_column_name()) return true;

    if (expr.has_regex_op()) {
        const auto& rx = expr.regex_op();
        // Find column value (strip table prefix for lookup)
        std::string col = rx.column();
        auto dot = col.find('.');
        if (dot != std::string::npos) col = col.substr(dot + 1);
        auto it = row.find(col);
        if (it == row.end()) return rx.negated();
        std::string val = DecodeValueToString(it->second);
        // Convert SQL LIKE pattern to regex: % -> .*, _ -> .
        std::string pattern = rx.pattern();
        // If pattern contains SQL LIKE wildcards, convert them
        bool is_like = (pattern.find('%') != std::string::npos ||
                        pattern.find('_') != std::string::npos);
        std::string re_pattern;
        if (is_like) {
            re_pattern = "^";
            for (char c : pattern) {
                if (c == '%') re_pattern += ".*";
                else if (c == '_') re_pattern += ".";
                else if (std::string(".^$*+?{}[]|()\\").find(c) != std::string::npos)
                    re_pattern += std::string("\\") + c;
                else re_pattern += c;
            }
            re_pattern += "$";
        } else {
            re_pattern = pattern;
        }
        bool matched = std::regex_search(val, std::regex(re_pattern));
        return rx.negated() ? !matched : matched;
    }

    if (expr.has_binary_op()) {
        const auto& bin = expr.binary_op();
        if (bin.op() == BinaryExpression::AND)
            return EvaluateWhere(bin.left(), row) && EvaluateWhere(bin.right(), row);
        if (bin.op() == BinaryExpression::OR)
            return EvaluateWhere(bin.left(), row) || EvaluateWhere(bin.right(), row);

        // Get left value
        Value left_val;
        if (bin.left().has_column_name()) {
            std::string col = bin.left().column_name();
            auto dot = col.find('.');
            if (dot != std::string::npos) col = col.substr(dot + 1);
            auto it = row.find(col);
            if (it == row.end()) return false;
            left_val = it->second;
        } else if (bin.left().has_literal()) {
            left_val = bin.left().literal();
        } else {
            return true;
        }

        // Get right value
        Value right_val;
        if (bin.right().has_literal()) {
            right_val = bin.right().literal();
            // Coerce literal type to match stored column type
            if (left_val.content_type() == Value::INT32 &&
                (right_val.content_type() == Value::INT32 ||
                 right_val.content_type() == Value::TEXT)) {
                try {
                    int32_t iv = std::stoi(right_val.content());
                    std::string bin_val(4, '\0');
                    memcpy(&bin_val[0], &iv, 4);
                    right_val.set_content(bin_val);
                    right_val.set_content_type(Value::INT32);
                } catch (...) {}
            } else if (left_val.content_type() == Value::INT64 &&
                       (right_val.content_type() == Value::INT32 ||
                        right_val.content_type() == Value::TEXT)) {
                try {
                    int64_t iv = std::stoll(right_val.content());
                    std::string bin_val(8, '\0');
                    memcpy(&bin_val[0], &iv, 8);
                    right_val.set_content(bin_val);
                    right_val.set_content_type(Value::INT64);
                } catch (...) {}
            } else if (left_val.content_type() == Value::DOUBLE &&
                       right_val.content_type() != Value::DOUBLE) {
                try {
                    double dv = std::stod(right_val.content());
                    std::string bin_val(8, '\0');
                    memcpy(&bin_val[0], &dv, 8);
                    right_val.set_content(bin_val);
                    right_val.set_content_type(Value::DOUBLE);
                } catch (...) {}
            }
        } else if (bin.right().has_column_name()) {
            std::string col = bin.right().column_name();
            auto dot = col.find('.');
            if (dot != std::string::npos) col = col.substr(dot + 1);
            auto it = row.find(col);
            if (it == row.end()) return false;
            right_val = it->second;
        } else {
            return true;
        }

        int cmp = CompareValues(left_val, right_val);
        switch (bin.op()) {
            case BinaryExpression::EQ:  return cmp == 0;
            case BinaryExpression::NEQ: return cmp != 0;
            case BinaryExpression::GT:  return cmp > 0;
            case BinaryExpression::GTE: return cmp >= 0;
            case BinaryExpression::LT:  return cmp < 0;
            case BinaryExpression::LTE: return cmp <= 0;
            default: return true;
        }
    }
    return true;
}

// Apply scalar function to a Value and return result as Value.
static Value ApplyScalarFunction(const FunctionCall& fc,
                                  const std::map<std::string, Value>& row) {
    Value result;
    result.set_content_type(Value::TEXT);

    auto get_arg_str = [&](int idx) -> std::string {
        if (idx >= fc.arguments_size()) return "";
        const auto& arg = fc.arguments(idx);
        if (arg.has_literal()) return arg.literal().content();
        if (arg.has_column_name()) {
            std::string col = arg.column_name();
            auto dot = col.find('.');
            if (dot != std::string::npos) col = col.substr(dot + 1);
            auto it = row.find(col);
            if (it != row.end()) return DecodeValueToString(it->second);
        }
        return "";
    };

    const std::string& fn = fc.function_name();
    if (fn == "upper") {
        result.set_content(absl::AsciiStrToUpper(get_arg_str(0)));
    } else if (fn == "lower") {
        result.set_content(absl::AsciiStrToLower(get_arg_str(0)));
    } else if (fn == "length") {
        result.set_content_type(Value::INT32);
        int32_t len = static_cast<int32_t>(get_arg_str(0).size());
        std::string bin(4, '\0');
        memcpy(&bin[0], &len, 4);
        result.set_content(bin);
    } else if (fn == "trim") {
        std::string s = get_arg_str(0);
        auto start = s.find_first_not_of(" \t\n\r");
        auto end = s.find_last_not_of(" \t\n\r");
        result.set_content(start == std::string::npos ? "" : s.substr(start, end - start + 1));
    } else if (fn == "substr") {
        std::string s = get_arg_str(0);
        int pos = 0, len = static_cast<int>(s.size());
        try { pos = std::stoi(get_arg_str(1)); } catch (...) {}
        try { len = std::stoi(get_arg_str(2)); } catch (...) {}
        if (pos < 0) pos = 0;
        if (pos >= static_cast<int>(s.size())) { result.set_content(""); }
        else result.set_content(s.substr(pos, len));
    } else if (fn == "concat") {
        result.set_content(get_arg_str(0) + get_arg_str(1));
    } else if (fn == "strfmt") {
        // Simple format: replace first %s/%d with arg value
        std::string fmt = get_arg_str(0);
        std::string val = get_arg_str(1);
        auto pos = fmt.find("%s");
        if (pos == std::string::npos) pos = fmt.find("%d");
        if (pos != std::string::npos)
            result.set_content(fmt.substr(0, pos) + val + fmt.substr(pos + 2));
        else
            result.set_content(fmt);
    } else {
        result.set_content(get_arg_str(0));
    }
    return result;
}

// Apply arithmetic/bitwise expression to a row.
static Value ApplyArithmetic(const ArithmeticExpression& arith,
                              const std::map<std::string, Value>& row) {
    auto get_val = [&](const Expression& e) -> double {
        if (e.has_literal()) {
            try { return std::stod(e.literal().content()); } catch (...) { return 0; }
        }
        if (e.has_column_name()) {
            std::string col = e.column_name();
            auto dot = col.find('.');
            if (dot != std::string::npos) col = col.substr(dot + 1);
            auto it = row.find(col);
            if (it != row.end()) {
                try { return std::stod(DecodeValueToString(it->second)); } catch (...) {}
            }
        }
        return 0;
    };

    double l = get_val(arith.left());
    double r = get_val(arith.right());
    double res = 0;
    switch (arith.op()) {
        case ArithmeticExpression::ADD:    res = l + r; break;
        case ArithmeticExpression::SUB:    res = l - r; break;
        case ArithmeticExpression::MUL:    res = l * r; break;
        case ArithmeticExpression::DIV:    res = (r != 0) ? l / r : 0; break;
        case ArithmeticExpression::MOD:    res = std::fmod(l, r); break;
        case ArithmeticExpression::POW:    res = std::pow(l, r); break;
        case ArithmeticExpression::BITAND: res = static_cast<int64_t>(l) & static_cast<int64_t>(r); break;
        case ArithmeticExpression::BITOR:  res = static_cast<int64_t>(l) | static_cast<int64_t>(r); break;
        case ArithmeticExpression::BITXOR: res = static_cast<int64_t>(l) ^ static_cast<int64_t>(r); break;
        default: break;
    }
    Value v;
    v.set_content_type(Value::DOUBLE);
    double dv = res;
    std::string bin(8, '\0');
    memcpy(&bin[0], &dv, 8);
    v.set_content(bin);
    return v;
}

// Evaluate a SelectItem against a row, returning the output Value and column name.
static std::pair<std::string, Value> EvalSelectItem(
        const SelectItem& item,
        const std::map<std::string, Value>& row,
        int item_idx) {
    std::string col_name = item.alias().empty()
        ? "col" + std::to_string(item_idx) : item.alias();

    if (item.has_column()) {
        std::string col = item.column();
        col_name = item.alias().empty() ? col : item.alias();
        auto dot = col.find('.');
        std::string bare = (dot != std::string::npos) ? col.substr(dot + 1) : col;
        auto it = row.find(bare);
        Value v;
        if (it != row.end()) v = it->second;
        return {col_name, v};
    }
    if (item.has_function_call()) {
        Value v = ApplyScalarFunction(item.function_call(), row);
        if (!item.alias().empty()) col_name = item.alias();
        else col_name = item.function_call().function_name();
        return {col_name, v};
    }
    if (item.has_arithmetic()) {
        Value v = ApplyArithmetic(item.arithmetic(), row);
        return {col_name, v};
    }
    return {col_name, Value{}};
}

// Post-process rows: apply full WHERE filter, GROUP BY + aggregation,
// ORDER BY, LIMIT, and scalar select items.
static SqlQueryResponse PostProcess(
        const SelectStatement& stmt,
        const std::vector<std::string>& all_cols,
        const std::vector<std::map<std::string, Value>>& all_rows) {

    SqlQueryResponse resp;

    // 1. Filter rows by WHERE clause (full expression evaluation).
    std::vector<std::map<std::string, Value>> rows;
    for (const auto& row : all_rows) {
        if (!stmt.has_where_clause() || EvaluateWhere(stmt.where_clause(), row))
            rows.push_back(row);
    }

    // 2. Determine output columns from select_items (or fall back to all_cols).
    bool has_agg = false;
    for (const auto& item : stmt.select_items()) {
        if (item.has_aggregate()) { has_agg = true; break; }
    }

    // 3. GROUP BY + aggregation.
    if (has_agg || stmt.has_group_by()) {
        std::vector<std::string> group_cols;
        if (stmt.has_group_by())
            for (const auto& c : stmt.group_by().columns()) group_cols.push_back(c);

        // Group rows by group key.
        std::vector<std::string> group_keys_ordered;
        std::map<std::string, std::vector<std::map<std::string, Value>>> groups;
        for (const auto& row : rows) {
            std::string key;
            for (const auto& gc : group_cols) {
                auto it = row.find(gc);
                key += (it != row.end() ? DecodeValueToString(it->second) : "") + "\x01";
            }
            if (groups.find(key) == groups.end()) group_keys_ordered.push_back(key);
            groups[key].push_back(row);
        }
        if (groups.empty() && has_agg) {
            // Aggregate over all rows as one group.
            groups[""] = rows;
            group_keys_ordered.push_back("");
        }

        // Build output columns list.
        std::vector<std::string> out_cols;
        for (const auto& item : stmt.select_items()) {
            if (item.has_column()) {
                std::string c = item.column();
                out_cols.push_back(item.alias().empty() ? c : item.alias());
            } else if (item.has_aggregate()) {
                const auto& agg = item.aggregate();
                std::string name;
                switch (agg.agg_type()) {
                    case AggregateFunction::COUNT: name = "count"; break;
                    case AggregateFunction::AVG:   name = "avg";   break;
                    case AggregateFunction::SUM:   name = "sum";   break;
                    case AggregateFunction::MIN:   name = "min";   break;
                    case AggregateFunction::MAX:   name = "max";   break;
                    case AggregateFunction::FIRST: name = "first"; break;
                    case AggregateFunction::LAST:  name = "last";  break;
                    default: name = "agg"; break;
                }
                out_cols.push_back(item.alias().empty() ? name : item.alias());
            } else if (item.has_function_call()) {
                out_cols.push_back(item.alias().empty() ? item.function_call().function_name() : item.alias());
            } else {
                out_cols.push_back(item.alias().empty() ? "expr" : item.alias());
            }
        }
        for (const auto& c : out_cols) resp.add_columns(c);

        // Compute aggregates per group.
        for (const auto& gkey : group_keys_ordered) {
            const auto& grow = groups[gkey];
            auto* out_row = resp.add_rows();
            int idx = 0;
            for (const auto& item : stmt.select_items()) {
                if (item.has_column()) {
                    std::string col = item.column();
                    auto dot = col.find('.');
                    std::string bare = (dot != std::string::npos) ? col.substr(dot+1) : col;
                    Value v;
                    if (!grow.empty()) {
                        auto it = grow[0].find(bare);
                        if (it != grow[0].end()) v = it->second;
                    }
                    *out_row->add_values() = v;
                } else if (item.has_aggregate()) {
                    const auto& agg = item.aggregate();
                    std::string col = agg.column();
                    auto dot = col.find('.');
                    std::string bare = (dot != std::string::npos) ? col.substr(dot+1) : col;
                    Value v;
                    v.set_content_type(Value::DOUBLE);
                    switch (agg.agg_type()) {
                        case AggregateFunction::COUNT: {
                            int64_t cnt = static_cast<int64_t>(grow.size());
                            v.set_content_type(Value::INT64);
                            std::string bin(8, '\0'); memcpy(&bin[0], &cnt, 8);
                            v.set_content(bin);
                            break;
                        }
                        case AggregateFunction::AVG: {
                            double sum = 0; int n = 0;
                            for (const auto& r : grow) {
                                auto it = r.find(bare);
                                if (it != r.end()) {
                                    try { sum += std::stod(DecodeValueToString(it->second)); n++; }
                                    catch (...) {}
                                }
                            }
                            double avg = n > 0 ? sum / n : 0;
                            std::string bin(8, '\0'); memcpy(&bin[0], &avg, 8);
                            v.set_content(bin);
                            break;
                        }
                        case AggregateFunction::SUM: {
                            double sum = 0;
                            for (const auto& r : grow) {
                                auto it = r.find(bare);
                                if (it != r.end()) {
                                    try { sum += std::stod(DecodeValueToString(it->second)); }
                                    catch (...) {}
                                }
                            }
                            std::string bin(8, '\0'); memcpy(&bin[0], &sum, 8);
                            v.set_content(bin);
                            break;
                        }
                        case AggregateFunction::MIN: {
                            Value best;
                            bool found = false;
                            for (const auto& r : grow) {
                                auto it = r.find(bare);
                                if (it != r.end()) {
                                    if (!found || CompareValues(it->second, best) < 0) {
                                        best = it->second; found = true;
                                    }
                                }
                            }
                            v = found ? best : Value{};
                            break;
                        }
                        case AggregateFunction::MAX: {
                            Value best;
                            bool found = false;
                            for (const auto& r : grow) {
                                auto it = r.find(bare);
                                if (it != r.end()) {
                                    if (!found || CompareValues(it->second, best) > 0) {
                                        best = it->second; found = true;
                                    }
                                }
                            }
                            v = found ? best : Value{};
                            break;
                        }
                        case AggregateFunction::FIRST: {
                            if (!grow.empty()) {
                                auto it = grow.front().find(bare);
                                if (it != grow.front().end()) v = it->second;
                            }
                            break;
                        }
                        case AggregateFunction::LAST: {
                            if (!grow.empty()) {
                                auto it = grow.back().find(bare);
                                if (it != grow.back().end()) v = it->second;
                            }
                            break;
                        }
                        default: break;
                    }
                    *out_row->add_values() = v;
                } else {
                    auto [cname, v] = EvalSelectItem(item, grow.empty() ? std::map<std::string,Value>{} : grow[0], idx);
                    *out_row->add_values() = v;
                }
                idx++;
            }
        }

        // Apply ORDER BY on aggregated result.
        if (stmt.has_order_by() && stmt.order_by().items_size() > 0) {
            // Build sortable rows from resp.
            std::vector<int> order;
            for (int i = 0; i < resp.rows_size(); i++) order.push_back(i);
            const auto& ob = stmt.order_by();
            std::sort(order.begin(), order.end(), [&](int a, int b) {
                for (const auto& item : ob.items()) {
                    // Find column index in out_cols
                    int ci = -1;
                    for (int i = 0; i < (int)out_cols.size(); i++) {
                        if (out_cols[i] == item.column()) { ci = i; break; }
                    }
                    if (ci < 0) continue;
                    const Value& va = resp.rows(a).values(ci);
                    const Value& vb = resp.rows(b).values(ci);
                    int cmp = CompareValues(va, vb);
                    if (cmp != 0) return item.descending() ? cmp > 0 : cmp < 0;
                }
                return false;
            });
            // Reorder rows.
            google::protobuf::RepeatedPtrField<SqlRow> sorted;
            for (int i : order) *sorted.Add() = resp.rows(i);
            *resp.mutable_rows() = sorted;
        }

        // Apply LIMIT on aggregated result.
        if (stmt.has_limit() && stmt.limit() > 0 && resp.rows_size() > stmt.limit()) {
            resp.mutable_rows()->DeleteSubrange(stmt.limit(), resp.rows_size() - stmt.limit());
        }

        resp.mutable_status()->set_code(Status::OK);
        return resp;
    }

    // 4. No aggregation: evaluate select items per row.
    // Determine output columns.
    bool star = (stmt.select_items_size() == 1 && stmt.select_items(0).has_column()
                 && stmt.select_items(0).column() == "*");
    std::vector<std::string> out_cols;
    if (star || stmt.select_items_size() == 0) {
        out_cols = all_cols;
    } else {
        for (int i = 0; i < stmt.select_items_size(); i++) {
            auto [cname, v] = EvalSelectItem(stmt.select_items(i), {}, i);
            out_cols.push_back(cname);
        }
    }
    for (const auto& c : out_cols) resp.add_columns(c);

    // 5. ORDER BY.
    if (stmt.has_order_by() && stmt.order_by().items_size() > 0) {
        const auto& ob = stmt.order_by();
        std::stable_sort(rows.begin(), rows.end(),
            [&](const std::map<std::string,Value>& a, const std::map<std::string,Value>& b) {
                for (const auto& item : ob.items()) {
                    std::string col = item.column();
                    auto dot = col.find('.');
                    if (dot != std::string::npos) col = col.substr(dot+1);
                    auto ia = a.find(col), ib = b.find(col);
                    if (ia == a.end() || ib == b.end()) continue;
                    int cmp = CompareValues(ia->second, ib->second);
                    if (cmp != 0) return item.descending() ? cmp > 0 : cmp < 0;
                }
                return false;
            });
    }

    // 6. LIMIT.
    if (stmt.has_limit() && stmt.limit() > 0 &&
        static_cast<int64_t>(rows.size()) > stmt.limit()) {
        rows.resize(static_cast<size_t>(stmt.limit()));
    }

    // 7. Build output rows.
    for (const auto& row : rows) {
        auto* out_row = resp.add_rows();
        if (star || stmt.select_items_size() == 0) {
            for (const auto& col : all_cols) {
                auto it = row.find(col);
                if (it != row.end()) *out_row->add_values() = it->second;
                else out_row->add_values()->set_content_type(Value::BINARY);
            }
        } else {
            for (int i = 0; i < stmt.select_items_size(); i++) {
                auto [cname, v] = EvalSelectItem(stmt.select_items(i), row, i);
                *out_row->add_values() = v;
            }
        }
    }

    resp.mutable_status()->set_code(Status::OK);
    return resp;
}

// ---------------------------------------------------------------------------
// Schema helpers
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Sequence helpers
// ---------------------------------------------------------------------------

SequenceSchema SqlEngine::GetSequenceSchema(const std::string& seq_name) {
    GetRequest req;
    req.set_key("_sequence:" + seq_name);
    GetResponse resp;
    backend_->Get(req, resp);
    SequenceSchema schema;
    if (resp.status().code() == Status::OK) {
        schema.ParseFromString(resp.value().content());
    }
    return schema;
}

void SqlEngine::SaveSequenceSchema(const SequenceSchema& schema) {
    PutRequest req;
    req.set_key("_sequence:" + schema.name());
    schema.SerializeToString(req.mutable_value()->mutable_content());
    req.mutable_value()->set_content_type(Value::PROTO);
    PutResponse resp;
    backend_->Put(req, resp);
}

int64_t SqlEngine::NextSequenceValue(const std::string& seq_name) {
    const std::string lock_key = "sequence:" + seq_name;

    if (lock_manager_) {
        // Distributed path: acquire Raft-backed lock, then read-modify-write RocksDB.
        auto guard = lock_manager_->Lock(lock_key);
        if (!guard) {
            LOG(ERROR) << "SqlEngine: failed to acquire distributed lock for sequence " << seq_name;
            return -1;
        }
        SequenceSchema schema = GetSequenceSchema(seq_name);
        if (schema.name().empty()) return -1;
        int64_t val = schema.start();
        schema.set_start(val + schema.increment());
        SaveSequenceSchema(schema);
        return val;
        // guard destructor releases the distributed lock
    }

    // Fallback: local read-modify-write with per-sequence mutex.
    // Only safe when a single watzup instance is running.
    std::shared_ptr<std::mutex> seq_mu;
    {
        std::lock_guard<std::mutex> map_lk(sequence_map_mu_);
        auto it = sequence_mutexes_.find(seq_name);
        if (it == sequence_mutexes_.end()) {
            seq_mu = std::make_shared<std::mutex>();
            sequence_mutexes_[seq_name] = seq_mu;
        } else {
            seq_mu = it->second;
        }
    }
    std::lock_guard<std::mutex> seq_lk(*seq_mu);

    SequenceSchema schema = GetSequenceSchema(seq_name);
    if (schema.name().empty()) return -1;
    int64_t val = schema.start();
    schema.set_start(val + schema.increment());
    SaveSequenceSchema(schema);
    return val;
}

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

SqlQueryResponse SqlEngine::ExecuteCreateSequence(const CreateSequenceStatement& stmt) {
    SequenceSchema schema;
    schema.set_name(stmt.sequence_name());
    schema.set_start(stmt.start() == 0 ? 1 : stmt.start());
    schema.set_increment(stmt.increment() == 0 ? 1 : stmt.increment());
    SaveSequenceSchema(schema);
    SqlQueryResponse resp;
    resp.mutable_status()->set_code(Status::OK);
    return resp;
}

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
    const std::string table_lock_key = "table:" + stmt.table_name();

    // Acquire distributed lock (or local mutex fallback) for the table.
    // This serializes concurrent INSERTs across all watzup instances.
    std::shared_ptr<std::mutex> local_mu;
    std::unique_lock<std::mutex> local_lk;

    if (lock_manager_) {
        auto dist_guard = lock_manager_->Lock(table_lock_key);
        if (!dist_guard) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message("Failed to acquire distributed lock for table: " + stmt.table_name());
            return resp;
        }
        // Execute the insert while holding the distributed lock
        TableSchema schema = GetTableSchema(stmt.table_name());
        if (schema.name().empty()) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message("Table not found: " + stmt.table_name());
            return resp;
        }
        return ExecuteInsertWithSchema(stmt, schema);
        // dist_guard destructor releases the lock here
    }

    // Local mutex fallback for single-instance deployments
    {
        std::lock_guard<std::mutex> map_lk(table_map_mu_);
        auto it = table_mutexes_.find(stmt.table_name());
        if (it == table_mutexes_.end()) {
            local_mu = std::make_shared<std::mutex>();
            table_mutexes_[stmt.table_name()] = local_mu;
        } else {
            local_mu = it->second;
        }
    }
    local_lk = std::unique_lock<std::mutex>(*local_mu);

    TableSchema schema = GetTableSchema(stmt.table_name());
    if (schema.name().empty()) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message("Table not found: " + stmt.table_name());
        return resp;
    }
    return ExecuteInsertWithSchema(stmt, schema);
}

SqlQueryResponse SqlEngine::ExecuteInsertWithSchema(const InsertStatement& stmt,
                                                     const TableSchema& schema) {
    SqlQueryResponse resp;

    std::map<std::string, Value::ContentType> col_types;
    std::string pk_col_name;
    for (const auto& col : schema.columns()) {
        col_types[col.name()] = col.type();
        if (col.is_primary_key()) pk_col_name = col.name();
    }
    if (pk_col_name.empty() && schema.columns_size() > 0)
        pk_col_name = schema.columns(0).name();

    // Find sequence name for PK column (if any)
    std::string pk_seq_name;
    for (const auto& col : schema.columns()) {
        if (col.is_primary_key() && !col.sequence_name().empty()) {
            pk_seq_name = col.sequence_name();
            break;
        }
    }

    std::string pk_val;
    for (int i = 0; i < stmt.columns_size(); ++i) {
        if (stmt.columns(i) == pk_col_name) {
            pk_val = stmt.values(i).content();
            break;
        }
    }
    // Auto-generate PK from sequence if not provided
    if (pk_val.empty() && !pk_seq_name.empty()) {
        int64_t next = NextSequenceValue(pk_seq_name);
        if (next < 0) {
            resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
            resp.mutable_status()->set_message("Sequence not found: " + pk_seq_name);
            return resp;
        }
        pk_val = std::to_string(next);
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
    // If PK was auto-generated from a sequence, write it into the PK column family
    // so that SELECT scans (which scan table:pk_col) can discover the row.
    bool pk_col_in_stmt = false;
    for (int i = 0; i < stmt.columns_size(); ++i) {
        if (stmt.columns(i) == pk_col_name) { pk_col_in_stmt = true; break; }
    }
    if (!pk_col_in_stmt && !pk_seq_name.empty()) {
        PutRequest preq;
        preq.set_column_family(stmt.table_name() + ":" + pk_col_name);
        preq.set_key(pk_val);
        EncodeValue(pk_val, col_types[pk_col_name], *preq.mutable_value());
        PutResponse presp;
        backend_->Put(preq, presp);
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

    // Collect all columns for full-row fetch (needed for WHERE/ORDER BY on any col).
    std::vector<std::string> all_cols;
    for (const auto& col : schema.columns()) all_cols.push_back(col.name());

    std::vector<std::pair<std::string, Value>> kvs;
    std::string status_text;
    if (!backend_->Scan(sreq, 1000, kvs, &status_text, contributing_tasks)) {
        resp.mutable_status()->set_code(Status::INTERNAL_ERROR);
        resp.mutable_status()->set_message(status_text);
        return resp;
    }

    // Fetch all columns for every scanned key into row maps.
    std::vector<std::map<std::string, Value>> all_rows;
    for (const auto& kv : kvs) {
        std::map<std::string, Value> row;
        for (const auto& col : all_cols) {
            GetRequest greq;
            greq.set_column_family(stmt.table_name() + ":" + col);
            greq.set_key(kv.first);
            GetResponse gresp;
            backend_->Get(greq, gresp);
            if (gresp.status().code() == Status::OK)
                row[col] = gresp.value();
        }
        all_rows.push_back(std::move(row));
    }

    return PostProcess(stmt, all_cols, all_rows);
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
