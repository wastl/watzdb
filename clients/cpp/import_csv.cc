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
ABSL_FLAG(int, key_col, 0, "Zero-based index of the key column.");
ABSL_FLAG(int, value_col, 1, "Zero-based index of the value column.");
ABSL_FLAG(bool, use_batch, false, "Use Watzup WriteBatch instead of per-key Put.");
ABSL_FLAG(int, batch_size, 500, "Number of rows per batch when --use_batch is set.");
ABSL_FLAG(std::string, content_type, "TEXT", "Content type for imported data (TEXT, JSON, HTML, XML, CSS, JPG, PNG, GIF, PDF, BINARY).");
ABSL_FLAG(std::string, charset, "UTF8", "Charset for imported data (UTF8, UTF16, ISO8859_1, UNKNOWN).");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    // Extract and validate flags
    const std::string addrs_flag = absl::GetFlag(FLAGS_watzup_addrs);
    const std::string file_flag = absl::GetFlag(FLAGS_file);
    const std::string delimiter_flag = absl::GetFlag(FLAGS_delimiter);
    const bool has_header = absl::GetFlag(FLAGS_has_header);
    const int key_col = absl::GetFlag(FLAGS_key_col);
    const int value_col = absl::GetFlag(FLAGS_value_col);

    if (addrs_flag.empty() || file_flag.empty()) {
        std::cerr << "Missing required flags: --watzup_addrs and --file must be provided.\n";
        return 1;
    }

    // Build target string for gRPC (round-robin across comma-separated backends)
    std::string target = addrs_flag;

    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
    std::unique_ptr<watzdb::WatzupProxy::Stub> stub = watzdb::WatzupProxy::NewStub(channel);

    char delim_char = delimiter_flag.empty() ? ',' : delimiter_flag[0];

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

    size_t ok = 0, fail = 0;
    auto t_start = std::chrono::steady_clock::now();
    try {
        rapidcsv::Document doc(file_flag, rapidcsv::LabelParams(has_header ? 0 : -1, -1),
                               rapidcsv::SeparatorParams(delim_char));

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

                watzdb::WatzupPutRequest req;
                req.set_key(key);
                req.mutable_value()->set_content_type(ct);
                req.mutable_value()->set_charset(cs);
                req.mutable_value()->set_content(val);
                watzdb::WatzupPutResponse resp;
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
                watzdb::WatzupWriteBatchResponse wb_res;
                grpc::ClientContext ctx;
                ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                auto writer = stub->WriteBatch(&ctx, &wb_res);

                watzdb::WatzupWriteBatchRequest wb_req;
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
