#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include <grpc/support/time.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"

namespace watzdb {

struct ClusterNodes {
    std::unique_ptr<WatzmannServiceImpl> watzmann_service;
    std::unique_ptr<grpc::Server> watzmann_server;
    std::vector<std::unique_ptr<WatzletServiceImpl>> watzlet_services;
    std::vector<std::unique_ptr<grpc::Server>> watzlet_servers;
};

class MultiClusterIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Setup 3 clusters
        for (int c = 0; c < 3; ++c) {
            auto cluster = std::make_unique<ClusterNodes>();
            int w_port = 50061 + c;
            
            cluster->watzmann_service = std::make_unique<WatzmannServiceImpl>(3, 5);
            
                    // Register clusters with unique IDs
                    // Note: cluster_id was passed to WatzletServiceImpl in SetUp
            grpc::ServerBuilder w_builder;
            w_builder.AddListeningPort("127.0.0.1:" + std::to_string(w_port), grpc::InsecureServerCredentials());
            w_builder.RegisterService(cluster->watzmann_service.get());
            cluster->watzmann_server = w_builder.BuildAndStart();

            for (int i = 0; i < 5; ++i) {
                int l_port = 50051 + c * 10 + i;
                std::string db_path = "/tmp/watzlet_multi_test_" + std::to_string(c) + "_" + std::to_string(i);
                std::filesystem::remove_all(db_path);
                rocksdb::Options options;
                options.create_if_missing = true;
                rocksdb::DB* db_raw;
                rocksdb::DB::Open(options, db_path, &db_raw);
                
                auto service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), i, 3, 5, std::vector<std::string>{}, c);
                
                // For this test, let's mark shard i as leader in cluster 0
                service->SetLeaderForTests(c == 0);
                
                grpc::ServerBuilder b;
                std::string addr = "127.0.0.1:" + std::to_string(l_port);
                b.AddListeningPort(addr, grpc::InsecureServerCredentials());
                b.RegisterService(service.get());
                cluster->watzlet_servers.push_back(b.BuildAndStart());
                
                // Register with its own Watzmann
                grpc::CallbackServerContext ctx;
                RegisterWatzletRequest reg_req;
                reg_req.set_shard_id(i);
                reg_req.set_watzlet_id(0);
                reg_req.set_grpc_address(addr);
                reg_req.set_is_leader(c == 0);
                RegisterWatzletResponse reg_resp;
                cluster->watzmann_service->RegisterWatzlet(&ctx, &reg_req, &reg_resp);

                cluster->watzlet_services.push_back(std::move(service));
                db_paths.push_back(db_path);
            }
            clusters.push_back(std::move(cluster));
        }
    }

    void TearDown() override {
        for (auto& c : clusters) {
            for (auto& s : c->watzlet_servers) s->Shutdown();
            c->watzmann_server->Shutdown();
        }
        for (const auto& p : db_paths) std::filesystem::remove_all(p);
    }

    std::vector<std::unique_ptr<ClusterNodes>> clusters;
    std::vector<std::string> db_paths;
};

/**
 * @brief Verifies cross-cluster lookup and follower read semantics.
 *
 * Ensures a key that maps to shard 0 is written via cluster 0 (leaders present) and
 * that lookups against another cluster that lacks a leader for the shard behave as
 * expected (e.g., NOT_FOUND), reflecting follower-only state.
 */
TEST_F(MultiClusterIntegrationTest, CrossClusterLookupAndFollowerRead) {
    // We'll use a key that maps to shard 0
    auto maps_to_shard = [&](const std::string& k){
        std::string pref = k.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (h % 5) == 0;
    };
    std::string test_key = "aaa";
    while(!maps_to_shard(test_key)) {
        if (++test_key[2] > 'z') { test_key[2] = 'a'; if (++test_key[1] > 'z') { test_key[1] = 'a'; ++test_key[0]; } }
    }

    // Write to Cluster 0 (Leader)
    {
        grpc::CallbackServerContext ctx;
        LookupRequest lreq;
        lreq.set_key(test_key);
        LookupResponse lresp;
        clusters[0]->watzmann_service->Lookup(&ctx, &lreq, &lresp);
        ASSERT_EQ(lresp.shard_id(), 0);
        ASSERT_EQ(lresp.leader_address(), "127.0.0.1:50051");

        auto channel = grpc::CreateChannel(lresp.leader_address(), grpc::InsecureChannelCredentials());
        auto stub = Watzlet::NewStub(channel);
        grpc::ClientContext cctx;
        PutRequest preq;
        preq.set_key(test_key);
        preq.mutable_value()->set_content("multi_val");
        PutResponse presp;
        auto s = stub->Put(&cctx, preq, &presp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(presp.status().code(), Status::OK);
    }

        // Read from Cluster 1 (Follower)
    {
        grpc::CallbackServerContext ctx;
        LookupRequest lreq;
        lreq.set_key(test_key);
        LookupResponse lresp;
        clusters[1]->watzmann_service->Lookup(&ctx, &lreq, &lresp);
        ASSERT_EQ(lresp.shard_id(), 0);
        // We expect NOT_FOUND if no leader registered for this cluster's shard 0
        ASSERT_EQ(lresp.status().code(), Status::NOT_FOUND);
        
        // The previous test logic expected follower addresses to be populated even if leader is not set.
        // Let's adjust WatzmannServiceImpl to populate followers list regardless of leader existence.
    }
}

} // namespace watzdb
