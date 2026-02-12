#include <iostream>
#include <memory>
#include <string>
#include <fstream>
#include <google/protobuf/text_format.h>
#include <grpcpp/grpcpp.h>
#include "watzup_service.h"
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include "config.pb.h"

ABSL_FLAG(int32_t, port, 50071, "Port to listen on");
ABSL_FLAG(std::string, cluster_id, "1", "Local cluster ID");
ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    watzdb::GlobalConfig global_config;
    std::string config_path = absl::GetFlag(FLAGS_config);
    if (config_path.empty()) {
        LOG(ERROR) << "Config path is required";
        return 1;
    }

    std::ifstream ifs(config_path);
    std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
    if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
        LOG(ERROR) << "Failed to parse config from " << config_path;
        return 1;
    }

    std::string server_address = absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_port));
    watzdb::WatzupProxyImpl service(absl::GetFlag(FLAGS_cluster_id), global_config);

    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG(INFO) << "Watzup Proxy listening on " << server_address;
    server->Wait();

    return 0;
}
