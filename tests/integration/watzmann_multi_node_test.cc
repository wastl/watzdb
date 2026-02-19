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

        for (int i = 0; i < 3; ++i) {
            WatzmannConfig config;
            int rpc_port = 50261 + i;
            int web_port = 8261 + i;
            int prom_port = 9261 + i;
            int raft_port = 6261 + i;

            config.mutable_rpc()->set_port(rpc_port);
            config.mutable_web()->set_port(web_port);
            config.mutable_raft()->set_raft_endpoint("127.0.0.1:" + std::to_string(raft_port));
            config.mutable_raft()->set_heartbeat_interval_ms(100);
            config.mutable_raft()->set_election_timeout_lower_ms(500);
            config.mutable_raft()->set_election_timeout_upper_ms(1000);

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

            servers.push_back(std::move(server));
            // Give each node more time to start and join sequentially
            std::this_thread::sleep_for(std::chrono::seconds(3));
        }
        
        // Wait longer for cluster to form and elect a leader
        std::this_thread::sleep_for(std::chrono::seconds(5));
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

TEST_F(WatzmannMultiNodeTest, ReplicatesRegistrationToFollowers) {
    // 1. Find the leader
    int leader_idx = -1;
    for (int i = 0; i < 3; ++i) {
        auto channel = grpc::CreateChannel("localhost:" + std::to_string(50261 + i), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        
        // Use a dummy lookup or similar to check if it's leader? 
        // Actually, let's just try to register.
        RegisterWatzletRequest req;
        req.set_watzlet_id(0);
        req.set_grpc_address("watzlet-0:50051");
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        
        auto status = stub->RegisterWatzlet(&ctx, req, &resp);
        if (status.ok() && resp.status().code() == Status::OK) {
            leader_idx = i;
            break;
        }
    }
    
    ASSERT_NE(leader_idx, -1) << "Could not find a leader to accept registration";
    std::cout << "Leader found at index: " << leader_idx << std::endl;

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

    for (int retry = 0; retry < 20; ++retry) {
        int synced_count = 0;
        for (int i = 0; i < 3; ++i) {
            auto channel = grpc::CreateChannel("localhost:" + std::to_string(50261 + i), grpc::InsecureChannelCredentials());
            auto stub = Watzmann::NewStub(channel);
            LookupRequest lreq;
            lreq.set_key(key);
            LookupResponse lresp;
            grpc::ClientContext lctx;
            lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
            auto st = stub->Lookup(&lctx, lreq, &lresp);
            if (st.ok() && lresp.status().code() == Status::OK && lresp.leader_address() == "watzlet-0:50051") {
                synced_count++;
            } else {
                if (!st.ok()) LOG(INFO) << "Node " << i << " Lookup RPC failed: " << st.error_message();
                else LOG(INFO) << "Node " << i << " status: " << lresp.status().code() << ", addr: " << lresp.leader_address();
            }
        }
        if (synced_count == 3) {
            all_synced = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
    
    EXPECT_TRUE(all_synced) << "Not all nodes synced registration after 20 seconds";

    // 3. Verify on all nodes (including followers) via Lookup
    for (int i = 0; i < 3; ++i) {
        auto channel = grpc::CreateChannel("localhost:" + std::to_string(50261 + i), grpc::InsecureChannelCredentials());
        auto stub = Watzmann::NewStub(channel);
        
        LookupRequest lreq;
        // Prefix "abc" should map to some shard. Let's just check if we find ANY leader for ANY key.
        // Or better, check if shard 0 has a leader.
        lreq.set_key("abc"); // shard_id = hash("abc") % 5
        
        LookupResponse lresp;
        grpc::ClientContext lctx;
        lctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        
        auto status = stub->Lookup(&lctx, lreq, &lresp);
        ASSERT_TRUE(status.ok()) << "Lookup failed on node " << i;
        
        // Shard ID depends on hash, but let's check if the leader address is correct if it matches
        // Actually, let's just check the internal maps if possible, but gRPC Lookup is better.
        // We registered watzlet-0 for shard 0. Let's find a key that maps to shard 0.
        // WatzmannServiceImpl uses hash % 5.
        
        auto get_shard = [&](const std::string& key) {
            std::string prefix = key.substr(0, 3);
            return (std::hash<std::string>{}(prefix) % 5);
        };
        
        std::string key = "aaa";
        while (get_shard(key) != 0) {
            key[0]++;
        }
        
        lreq.set_key(key);
        grpc::ClientContext lctx2;
        lctx2.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        status = stub->Lookup(&lctx2, lreq, &lresp);
        
        ASSERT_TRUE(status.ok());
        EXPECT_EQ(lresp.status().code(), Status::OK) << "Node " << i << " did not find registered watzlet for shard 0";
        EXPECT_EQ(lresp.leader_address(), "watzlet-0:50051") << "Node " << i << " has wrong leader address for shard 0";
    }
}

} // namespace watzdb
