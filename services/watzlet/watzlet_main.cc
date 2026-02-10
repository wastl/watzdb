#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>
#include "watzlet_service.h"
#include "absl/strings/str_format.h"
#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/log.h"
#include "services/watzlet/raft_stuff.h"
#include <prometheus/exposer.h>
#include <fstream>
#include <google/protobuf/text_format.h>
#include "config.pb.h"

ABSL_FLAG(int32_t, port, 50051, "Port to listen on");
ABSL_FLAG(int32_t, prom_port, 9091, "Prometheus port");
ABSL_FLAG(std::string, db_path, "/tmp/watzlet_db", "Path to RocksDB");
ABSL_FLAG(int32_t, shard_id, 0, "Shard ID of this watzlet");
ABSL_FLAG(int32_t, prefix_len, 3, "Prefix length for sharding");
ABSL_FLAG(int32_t, server_id, 1, "RAFT Server ID");
ABSL_FLAG(std::string, raft_endpoint, "localhost:6001", "RAFT endpoint");

ABSL_FLAG(std::string, config, "", "Path to GlobalConfig textproto");

int main(int argc, char** argv) {
    absl::ParseCommandLine(argc, argv);

    watzdb::GlobalConfig global_config;
    int32_t prefix_len = absl::GetFlag(FLAGS_prefix_len);
    int32_t num_shards = 5; // Default

    std::string config_path = absl::GetFlag(FLAGS_config);
    if (!config_path.empty()) {
        std::ifstream ifs(config_path);
        std::string content((std::istreambuf_iterator<char>(ifs)), (std::istreambuf_iterator<char>()));
        if (!google::protobuf::TextFormat::ParseFromString(content, &global_config)) {
            LOG(ERROR) << "Failed to parse config from " << config_path;
        } else {
            prefix_len = global_config.prefix_len();
            // Find our cluster in global config if possible, or just use first cluster's num_shards
            if (global_config.clusters_size() > 0) {
                num_shards = global_config.clusters(0).num_shards();
            }
        }
    }

    // Prometheus setup
    prometheus::Exposer exposer{absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_prom_port))};
    auto registry = std::make_shared<prometheus::Registry>();

    rocksdb::DB* db_raw;
    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::Status status = rocksdb::DB::Open(options, absl::GetFlag(FLAGS_db_path), &db_raw);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to open RocksDB: " << status.ToString();
        return 1;
    }
    std::unique_ptr<rocksdb::DB> db(db_raw);

    // RAFT initialization
    nuraft::ptr<watzdb::WatzdbStateMachine> sm = nuraft::cs_new<watzdb::WatzdbStateMachine>(db.get(), registry.get());
    nuraft::ptr<watzdb::WatzdbStateManager> smgr = nuraft::cs_new<watzdb::WatzdbStateManager>(absl::GetFlag(FLAGS_server_id), absl::GetFlag(FLAGS_raft_endpoint));
    
    nuraft::raft_params params;
    params.heart_beat_interval_ = 200;
    params.election_timeout_lower_bound_ = 400;
    params.election_timeout_upper_bound_ = 800;

    nuraft::ptr<nuraft::rpc_listener> null_listener;
    nuraft::ptr<nuraft::logger> null_logger;
    nuraft::ptr<nuraft::rpc_client_factory> null_factory;
    nuraft::ptr<nuraft::delayed_task_scheduler> null_scheduler;

    nuraft::ptr<nuraft::context> ctx = nuraft::cs_new<nuraft::context>(
        (nuraft::ptr<nuraft::state_mgr>&)smgr,
        (nuraft::ptr<nuraft::state_machine>&)sm,
        (nuraft::ptr<nuraft::rpc_listener>&)null_listener,
        (nuraft::ptr<nuraft::logger>&)null_logger,
        (nuraft::ptr<nuraft::rpc_client_factory>&)null_factory,
        (nuraft::ptr<nuraft::delayed_task_scheduler>&)null_scheduler,
        params);

    nuraft::ptr<nuraft::raft_server> raft_instance = nuraft::cs_new<nuraft::raft_server>(ctx.get());

    ctx->set_cb_func([sm](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            sm->on_role_change(nuraft::srv_role::leader);
        } else if (type == nuraft::cb_func::BecomeFollower) {
            sm->on_role_change(nuraft::srv_role::follower);
        }
        return nuraft::cb_func::Ok;
    });

    if (raft_instance) {
        // Simple bootstrap: if we are the only server in the initial config,
        // we might need to call bootstrap() if it's the very first time.
        // Actually NuRaft will auto-become leader if it's the only node in the config
        // after some time.
    }
    
    exposer.RegisterCollectable(registry);

    watzdb::WatzletServiceImpl service(std::move(db), absl::GetFlag(FLAGS_shard_id), prefix_len, num_shards, raft_instance, registry.get(), "");

    grpc::ServerBuilder builder;
    std::string server_address = absl::StrFormat("0.0.0.0:%d", absl::GetFlag(FLAGS_port));
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);

    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG(INFO) << "Watzlet listening on " << server_address;
    server->Wait();

    return 0;
}
