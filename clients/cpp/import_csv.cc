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

    size_t ok = 0, fail = 0;
    try {
        rapidcsv::Document doc(file_flag, rapidcsv::LabelParams(has_header ? 0 : -1, -1),
                               rapidcsv::SeparatorParams(delim_char));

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
            req.set_value(val);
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
    } catch (const std::exception& e) {
        std::cerr << "Failed to process CSV file: " << e.what() << "\n";
        return 1;
    }

    std::cout << "Imported OK=" << ok << ", Failed=" << fail << "\n";
    return fail == 0 ? 0 : 2;
}
