#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <chrono>
#include <grpcpp/grpcpp.h>
#include "watzup.grpc.pb.h"

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/strings/str_split.h"
#include "absl/strings/str_join.h"

#include "rapidcsv.h"

ABSL_FLAG(std::string, watzup_addrs, "", "Comma-separated list of Watzup hosts (host:port,...) to connect to.");
ABSL_FLAG(std::string, file, "", "Path to the CSV file to import.");
ABSL_FLAG(std::string, delimiter, ",", "Field delimiter character (first byte is used).");
ABSL_FLAG(bool, has_header, false, "Whether the first line contains a header and should be skipped.");
ABSL_FLAG(int, key_col, 0, "Zero-based index of the key column (raw Put mode only).");
ABSL_FLAG(int, value_col, 1, "Zero-based index of the value column (raw Put mode only).");
ABSL_FLAG(bool, use_batch, false, "Use Watzup WriteBatch instead of per-key Put (raw Put mode only).");
ABSL_FLAG(int, batch_size, 500, "Number of rows per batch when --use_batch is set.");
ABSL_FLAG(std::string, content_type, "TEXT", "Content type for imported data (raw Put mode only).");
ABSL_FLAG(std::string, charset, "UTF8", "Charset for imported data (raw Put mode only).");

// SQL import mode flags
ABSL_FLAG(bool, sql_mode, false,
    "Use SQL INSERT mode: import CSV rows as SQL INSERT statements into --sql_table.");
ABSL_FLAG(std::string, sql_table, "",
    "Target SQL table name for --sql_mode import.");
ABSL_FLAG(std::string, sql_columns, "",
    "Comma-separated list of column names matching the CSV columns (required for --sql_mode). "
    "If --has_header is true and this flag is empty, the header row is used as column names.");

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static std::string EscapeSqlString(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 2);
    out += '\'';
    for (char c : s) {
        if (c == '\'') out += "''";
        else out += c;
    }
    out += '\'';
    return out;
}

static std::string BuildInsert(const std::string& table,
                                const std::vector<std::string>& cols,
                                const std::vector<std::string>& vals,
                                const std::vector<bool>& is_numeric) {
    std::string sql = "INSERT INTO " + table + " (";
    for (size_t i = 0; i < cols.size(); ++i) {
        if (i > 0) sql += ", ";
        sql += cols[i];
    }
    sql += ") VALUES (";
    for (size_t i = 0; i < vals.size(); ++i) {
        if (i > 0) sql += ", ";
        if (i < is_numeric.size() && is_numeric[i]) {
            sql += vals[i].empty() ? "0" : vals[i];
        } else {
            sql += EscapeSqlString(vals[i]);
        }
    }
    sql += ")";
    return sql;
}

// Heuristic: if every non-empty value in the column parses as a number, treat as numeric.
static std::vector<bool> DetectNumericColumns(const rapidcsv::Document& doc,
                                               size_t num_cols) {
    std::vector<bool> is_num(num_cols, true);
    size_t sample = std::min(doc.GetRowCount(), (size_t)50);
    for (size_t r = 0; r < sample; ++r) {
        auto row = doc.GetRow<std::string>(r);
        for (size_t c = 0; c < num_cols && c < row.size(); ++c) {
            if (!is_num[c]) continue;
            const std::string& v = row[c];
            if (v.empty()) continue;
            try { std::stod(v); }
            catch (...) { is_num[c] = false; }
        }
    }
    return is_num;
}

// ---------------------------------------------------------------------------
// SQL import
// ---------------------------------------------------------------------------

static int RunSqlImport(watzdb::WatzupProxy::Stub* stub,
                        const std::string& file,
                        char delim,
                        bool has_header,
                        const std::string& table,
                        std::vector<std::string> col_names) {
    rapidcsv::Document doc(file,
        rapidcsv::LabelParams(has_header ? 0 : -1, -1),
        rapidcsv::SeparatorParams(delim));

    size_t num_cols = doc.GetColumnCount();

    // If column names not provided, use header or positional names
    if (col_names.empty()) {
        if (has_header) {
            col_names = doc.GetColumnNames();
        } else {
            for (size_t i = 0; i < num_cols; ++i)
                col_names.push_back("col" + std::to_string(i));
        }
    }

    std::vector<bool> is_numeric = DetectNumericColumns(doc, col_names.size());

    size_t ok = 0, fail = 0;
    auto t_start = std::chrono::steady_clock::now();

    for (size_t i = 0; i < doc.GetRowCount(); ++i) {
        size_t line_no = i + (has_header ? 2 : 1);
        auto row = doc.GetRow<std::string>(i);

        if (row.size() < col_names.size()) {
            std::cerr << "Line " << line_no << ": not enough columns (got "
                      << row.size() << ", expected " << col_names.size() << ")\n";
            ++fail;
            continue;
        }

        std::vector<std::string> vals(row.begin(), row.begin() + col_names.size());
        std::string sql = BuildInsert(table, col_names, vals, is_numeric);

        watzdb::SqlQueryRequest req;
        req.set_sql(sql);
        watzdb::SqlQueryResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
        grpc::Status st = stub->SqlQuery(&ctx, req, &resp);

        if (st.ok() && resp.status().code() == watzdb::Status::OK) {
            ++ok;
        } else {
            ++fail;
            std::cerr << "Line " << line_no << ": INSERT failed: "
                      << (st.ok() ? resp.status().message() : st.error_message()) << "\n";
            if (fail <= 5) std::cerr << "  SQL: " << sql << "\n";
        }
    }

    auto t_end = std::chrono::steady_clock::now();
    double total_s = std::chrono::duration<double>(t_end - t_start).count();
    size_t total = ok + fail;
    double rate = total_s > 0 ? (double)total / total_s : 0.0;
    std::cout << "SQL import: OK=" << ok << ", Failed=" << fail
              << ", Time=" << total_s << "s, Rate=" << rate << " rows/s\n";
    return fail == 0 ? 0 : 2;
}

// ---------------------------------------------------------------------------
// Raw Put import (original behaviour)
// ---------------------------------------------------------------------------

static int RunRawImport(watzdb::WatzupProxy::Stub* stub,
                        const std::string& file,
                        char delim,
                        bool has_header,
                        int key_col,
                        int value_col,
                        watzdb::Value::ContentType ct,
                        watzdb::Value::Charset cs) {
    size_t ok = 0, fail = 0;
    auto t_start = std::chrono::steady_clock::now();
    try {
        rapidcsv::Document doc(file, rapidcsv::LabelParams(has_header ? 0 : -1, -1),
                               rapidcsv::SeparatorParams(delim));

        if (!absl::GetFlag(FLAGS_use_batch)) {
            for (size_t i = 0; i < doc.GetRowCount(); ++i) {
                size_t line_no = i + (has_header ? 2 : 1);
                std::vector<std::string> row = doc.GetRow<std::string>(i);

                if ((int)row.size() <= std::max(key_col, value_col)) {
                    std::cerr << "Line " << line_no << ": not enough columns (got " << row.size() << ")\n";
                    ++fail;
                    continue;
                }

                const std::string& key = row[key_col];
                const std::string& val = row[value_col];

                watzdb::PutRequest req;
                req.set_key(key);
                req.mutable_value()->set_content_type(ct);
                req.mutable_value()->set_charset(cs);
                req.mutable_value()->set_content(val);
                watzdb::PutResponse resp;
                grpc::ClientContext ctx;
                ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
                grpc::Status st = stub->Put(&ctx, req, &resp);
                if (st.ok() && resp.status().code() == watzdb::Status::OK) {
                    ++ok;
                } else {
                    ++fail;
                    std::cerr << "Line " << line_no << ": Put failed: "
                              << (st.ok() ? resp.status().message() : st.error_message()) << "\n";
                }
            }
        } else {
            const int bs = std::max(1, absl::GetFlag(FLAGS_batch_size));
            size_t num_rows = doc.GetRowCount();
            size_t idx = 0;
            while (idx < num_rows) {
                size_t end = std::min(idx + (size_t)bs, num_rows);
                watzdb::WriteBatchResponse wb_res;
                grpc::ClientContext ctx;
                ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                auto writer = stub->WriteBatch(&ctx, &wb_res);

                watzdb::WriteBatchRequest wb_req;
                bool any = false;
                for (size_t i = idx; i < end; ++i) {
                    size_t line_no = i + (has_header ? 2 : 1);
                    std::vector<std::string> row = doc.GetRow<std::string>(i);
                    if ((int)row.size() <= std::max(key_col, value_col)) {
                        std::cerr << "Line " << line_no << ": not enough columns (got " << row.size() << ")\n";
                        ++fail;
                        continue;
                    }
                    const std::string& key = row[key_col];
                    const std::string& val = row[value_col];
                    auto* kv = wb_req.add_puts();
                    kv->set_key(key);
                    kv->mutable_value()->set_content_type(ct);
                    kv->mutable_value()->set_charset(cs);
                    kv->mutable_value()->set_content(val);
                    any = true;
                }

                if (any) {
                    if (!writer->Write(wb_req)) {
                        fail += (end - idx);
                        std::cerr << "Batch write failed to send (rows " << idx << "-" << (end - 1) << ")\n";
                    } else {
                        writer->WritesDone();
                        auto s = writer->Finish();
                        if (s.ok() && wb_res.status().code() == watzdb::Status::OK) {
                            ok += (end - idx);
                        } else {
                            fail += (end - idx);
                            std::cerr << "Batch write failed: " << (s.ok() ? wb_res.status().message() : s.error_message()) << "\n";
                        }
                    }
                }
                idx = end;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Failed to process CSV file: " << e.what() << "\n";
        return 1;
    }

    auto t_end = std::chrono::steady_clock::now();
    double total_ms = std::chrono::duration<double, std::milli>(t_end - t_start).count();
    double total_s = total_ms / 1000.0;
    size_t total = ok + fail;
    double rate = total_s > 0 ? (double)total / total_s : 0.0;
    std::cout << "Imported OK=" << ok << ", Failed=" << fail << ", Time=" << total_s << "s, Rate=" << rate << " rows/s\n";
    return fail == 0 ? 0 : 2;
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    const std::string addrs_flag = absl::GetFlag(FLAGS_watzup_addrs);
    const std::string file_flag  = absl::GetFlag(FLAGS_file);
    const std::string delimiter_flag = absl::GetFlag(FLAGS_delimiter);
    const bool has_header = absl::GetFlag(FLAGS_has_header);
    const bool sql_mode   = absl::GetFlag(FLAGS_sql_mode);

    if (addrs_flag.empty() || file_flag.empty()) {
        std::cerr << "Missing required flags: --watzup_addrs and --file must be provided.\n";
        return 1;
    }

    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    auto channel = grpc::CreateCustomChannel(addrs_flag, grpc::InsecureChannelCredentials(), args);
    std::unique_ptr<watzdb::WatzupProxy::Stub> stub = watzdb::WatzupProxy::NewStub(channel);

    char delim_char = delimiter_flag.empty() ? ',' : delimiter_flag[0];

    if (sql_mode) {
        const std::string table = absl::GetFlag(FLAGS_sql_table);
        if (table.empty()) {
            std::cerr << "--sql_table is required when --sql_mode is set.\n";
            return 1;
        }
        std::vector<std::string> col_names;
        const std::string cols_flag = absl::GetFlag(FLAGS_sql_columns);
        if (!cols_flag.empty()) {
            col_names = absl::StrSplit(cols_flag, ',');
        }
        return RunSqlImport(stub.get(), file_flag, delim_char, has_header, table, col_names);
    }

    // Raw Put mode
    const int key_col   = absl::GetFlag(FLAGS_key_col);
    const int value_col = absl::GetFlag(FLAGS_value_col);

    watzdb::Value::ContentType ct = watzdb::Value::TEXT;
    std::string ct_flag = absl::GetFlag(FLAGS_content_type);
    if (ct_flag == "JSON") ct = watzdb::Value::JSON;
    else if (ct_flag == "HTML") ct = watzdb::Value::HTML;
    else if (ct_flag == "XML") ct = watzdb::Value::XML;
    else if (ct_flag == "CSS") ct = watzdb::Value::CSS;
    else if (ct_flag == "JPG") ct = watzdb::Value::JPG;
    else if (ct_flag == "PNG") ct = watzdb::Value::PNG;
    else if (ct_flag == "GIF") ct = watzdb::Value::GIF;
    else if (ct_flag == "PDF") ct = watzdb::Value::PDF;
    else if (ct_flag == "BINARY") ct = watzdb::Value::BINARY;

    watzdb::Value::Charset cs = watzdb::Value::UTF8;
    std::string cs_flag = absl::GetFlag(FLAGS_charset);
    if (cs_flag == "UTF16") cs = watzdb::Value::UTF16;
    else if (cs_flag == "ISO8859_1") cs = watzdb::Value::ISO8859_1;
    else if (cs_flag == "UNKNOWN") cs = watzdb::Value::UNKNOWN;

    return RunRawImport(stub.get(), file_flag, delim_char, has_header,
                        key_col, value_col, ct, cs);
}
