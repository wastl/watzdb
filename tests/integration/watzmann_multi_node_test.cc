#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzmann/watzmann_server.h"
#include "config.pb.h"
#include "watzmann.grpc.pb.h"
#include "absl/log/initialize.h"
#include "absl/log/log.h"

namespace watzdb {

class WatzmannMultiNodeTest : public ::testing::Test {
protected:
    void SetUp() override {
        static std::once_flag init_log;
        std::call_once(init_log, []() {
            absl::InitializeLog();
        });

        // Use a faster heartbeat/election for tests (but not TOO fast)
        const int heartbeat_ms = 500;
        const int election_min_ms = 2000;
        const int election_max_ms = 4000;

        for (int i = 0; i < 3; ++i) {
            WatzmannConfig config;
            int rpc_port = 50261 + i;
            int web_port = 8261 + i;

            config.mutable_rpc()->set_port(rpc_port);
            config.mutable_web()->set_port(web_port);
            // IMPORTANT: Watzmann registers RAFT transport on the same gRPC server/port as RPC.
            // Therefore, advertise the RAFT endpoint as the RPC port to ensure peers can connect.
            config.mutable_raft()->set_raft_endpoint("127.0.0.1:" + std::to_string(rpc_port));
            config.mutable_raft()->set_heartbeat_interval_ms(heartbeat_ms);
            config.mutable_raft()->set_election_timeout_lower_ms(election_min_ms);
            config.mutable_raft()->set_election_timeout_upper_ms(election_max_ms);

            GlobalConfig global_cfg;
            global_cfg.set_prefix_len(3);
            auto* cluster = global_cfg.add_clusters();
            cluster->add_watzmann()->CopyFrom(config);
            for (int j = 0; j < 5; ++j) {
                cluster->add_shards()->add_watzlet();
            }

            auto server = std::make_unique<WatzmannServer>(config, global_cfg);
            auto status = server->Initialize();
            ASSERT_TRUE(status.ok()) << "Failed to initialize server: " << status.message();

            server_threads.push_back(std::thread([s = server.get()]() {
                s->Run();
            }));

            if (i == 0) {
                // Wait for first node to become leader
                bool leader_elected = false;
                for (int attempt = 0; attempt < 100; ++attempt) {
                    if (server->IsHealthy()) {
                        leader_elected = true;
                        break;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(200));
                }
                ASSERT_TRUE(leader_elected) << "Node 0 did not become leader in time";
                // Node 0 is the seed node (ID 0) and we verified it's healthy (meaning it's leader)
            } else {
                // Node i joins the cluster via node 0
                grpc::ChannelArguments args;
                args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 60000);
                args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 20000);
                args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
                auto channel = grpc::CreateCustomChannel("127.0.0.1:50261", grpc::InsecureChannelCredentials(), args);
                auto stub = Watzmann::NewStub(channel);
                
                WatzmannJoinClusterRequest req;
                req.set_server_id(i);
                // Join using the advertised RAFT endpoint (same as RPC port)
                req.set_endpoint("127.0.0.1:" + std::to_string(rpc_port));
                
                bool joined = false;
                std::string last_error;
                for (int attempt = 0; attempt < 60; ++attempt) {
                    WatzmannJoinClusterResponse resp;
                    grpc::ClientContext ctx;
                    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
                    auto status = stub->JoinCluster(&ctx, req, &resp);
                    if (status.ok()) {
                        if (resp.status().code() == Status::OK) {
                            joined = true;
                            break;
                        } else {
                            last_error = "Response error: " + resp.status().message() + " (Code: " + std::to_string(resp.status().code()) + ")";
                        }
                    } else {
                        last_error = "gRPC error: " + status.error_message() + " (Code: " + std::to_string(status.error_code()) + ")";
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(500));
                }
                ASSERT_TRUE(joined) << "Node " << i << " failed to join cluster via node 0. Last error: " << last_error;

                // Wait for cluster configuration to reflect new node and reach quorum
                bool synchronized = false;
                for (int attempt = 0; attempt < 100; ++attempt) {
                    // We wait until node 0 and the current node both report as healthy.
                    if (servers[0]->IsHealthy() && server->IsHealthy()) {
                        synchronized = true;
                        break;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(200));
                }
                // ASSERT_TRUE(synchronized) << "Node " << i << " did not reach health sync within timeout";
            }

            servers.push_back(std::move(server));
        }
        
        // Final grace period for stability
        std::this_thread::sleep_for(std::chrono::seconds(10));
    }

    void TearDown() override {
        for (auto& s : servers) s->Stop();
        for (auto& t : server_threads) {
            if (t.joinable()) t.join();
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::vector<std::unique_ptr<WatzmannServer>> servers;
    std::vector<std::thread> server_threads;
};

/**
 * @brief Tests that a Watzlet registration on the leader node is correctly replicated to followers.
 *
 * This test starts a 3-node Watzmann cluster, waits for a leader to be elected,
 * sends a RegisterWatzlet request to the leader, and then verifies that all nodes
 * (including followers) eventually have the registration in their state by performing
 * Lookups on each node.
 */
TEST_F(WatzmannMultiNodeTest, ReplicatesRegistrationToFollowers) {
        // 1. Find the leader
        int leader_idx = -1;
        for (int i = 0; i < 3; ++i) {
            auto channel = grpc::CreateChannel("localhost:" + std::to_string(50261 + i), grpc::InsecureChannelCredentials());
            auto stub = Watzmann::NewStub(channel);
            RegisterWatzletRequest try_req;
            try_req.set_shard_id(0);
            try_req.set_watzlet_id(0);
            try_req.set_grpc_address("watzlet-0:50051");
            try_req.set_is_leader(true);
            RegisterWatzletResponse try_resp;
            grpc::ClientContext try_ctx;
            try_ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            auto st = stub->RegisterWatzlet(&try_ctx, try_req, &try_resp);
            if (st.ok() && (try_resp.status().code() == Status::OK || try_resp.status().code() == Status::WRONG_SHARD || try_resp.status().code() == Status::NOT_LEADER)) {
                // OK or application error still means the node is responsive; consider it leader candidate only if OK.
                if (try_resp.status().code() == Status::OK) {
                    leader_idx = i;
                    break;
                }
            }
        }
        
        ASSERT_NE(leader_idx, -1) << "Could not find a leader to accept registration";
        std::cout << "Leader found at index: " << leader_idx << std::endl;

        grpc::ChannelArguments reg_args;
        reg_args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 60000);
        reg_args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 20000);
        reg_args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        auto channel = grpc::CreateCustomChannel("127.0.0.1:" + std::to_string(50261 + leader_idx), grpc::InsecureChannelCredentials(), reg_args);
        auto stub = Watzmann::NewStub(channel);
        
        RegisterWatzletRequest req;
        req.set_shard_id(0);
        req.set_watzlet_id(0);
        req.set_grpc_address("watzlet-0:50051");
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        
        auto status = stub->RegisterWatzlet(&ctx, req, &resp);
        ASSERT_TRUE(status.ok()) << "RegisterWatzlet failed: " << status.error_message();
        ASSERT_EQ(resp.status().code(), Status::OK);

        // 2. Wait a bit for replication to complete on all nodes
        bool all_synced = false;
        std::string key = "aaa";
        {
            auto get_shard = [&](const std::string& k) {
                std::string prefix = k.substr(0, 3);
                return (std::hash<std::string>{}(prefix) % 5);
            };
            while (get_shard(key) != 0) key[0]++;
        }

        for (int retry = 0; retry < 30; ++retry) {
            int synced_count = 0;
            for (int i = 0; i < 3; ++i) {
                auto channel_i = grpc::CreateChannel("localhost:" + std::to_string(50261 + i), grpc::InsecureChannelCredentials());
                auto stub_i = Watzmann::NewStub(channel_i);
                LookupRequest lreq;
                lreq.set_key(key);
                LookupResponse lresp;
                grpc::ClientContext lctx;
                lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
                auto st = stub_i->Lookup(&lctx, lreq, &lresp);
                if (st.ok() && lresp.status().code() == Status::OK && lresp.leader_address() == "watzlet-0:50051") {
                    synced_count++;
                }
            }
            if (synced_count == 3) {
                all_synced = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        
        EXPECT_TRUE(all_synced) << "Not all nodes synced registration after 30 seconds";
    }

} // namespace watzdb
