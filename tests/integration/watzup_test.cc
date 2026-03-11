#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include <grpc/support/time.h>
#include <google/protobuf/text_format.h>
#include "services/watzlet/watzlet_service.h"
#include "services/watzmann/watzmann_service.h"
#include "services/watzup/watzup_service.h"
#include "config.pb.h"

namespace watzdb {

struct FullCluster {
    std::string cluster_id;
    std::vector<std::unique_ptr<WatzmannServiceImpl>> watzmann_services;
    std::vector<std::unique_ptr<grpc::Server>> watzmann_servers;
    std::vector<std::unique_ptr<WatzletServiceImpl>> watzlet_services;
    std::vector<std::unique_ptr<grpc::Server>> watzlet_servers;
    std::vector<std::unique_ptr<WatzupProxyImpl>> watzup_services;
    std::vector<std::unique_ptr<grpc::Server>> watzup_servers;
    std::vector<std::string> watzmann_endpoints;
    std::vector<std::string> watzlet_endpoints;
    std::vector<std::string> watzup_endpoints;
};

/**
 * @brief Integration tests for the Watzup proxy behavior.
 *
 * These tests start minimal in-process clusters of Watzmann and Watzlet nodes
 * and verify that Watzup:
 * - performs basic end-to-end Put/Get successfully, and
 * - can fail over to another cluster by locating an alternative leader when the
 *   primary cluster’s shard leader is unavailable.
 */
class WatzupIntegrationTest : public ::testing::Test {
protected:
    void SetupCluster(FullCluster& cluster, int cluster_idx, int num_watzmann, int num_watzlets, int num_watzup, const GlobalConfig& global_config) {
        cluster.cluster_id = std::to_string(cluster_idx + 1);
        
        // 1. Watzmann
        for (int i = 0; i < num_watzmann; ++i) {
            int port = 51000 + cluster_idx * 100 + i;
            std::string addr = "127.0.0.1:" + std::to_string(port);
            cluster.watzmann_endpoints.push_back(addr);
            
            auto service = std::make_unique<WatzmannServiceImpl>(3, num_watzlets, std::shared_ptr<RaftInterface>());
            grpc::ServerBuilder builder;
            builder.AddListeningPort(addr, grpc::InsecureServerCredentials());
            builder.RegisterService(service.get());
            cluster.watzmann_servers.push_back(builder.BuildAndStart());
            cluster.watzmann_services.push_back(std::move(service));
        }

        // 2. Watzlets
        for (int i = 0; i < num_watzlets; ++i) {
            int port = 52000 + cluster_idx * 100 + i;
            std::string addr = "127.0.0.1:" + std::to_string(port);
            cluster.watzlet_endpoints.push_back(addr);
            
            std::string db_path = "/tmp/watzup_test_cluster_" + cluster.cluster_id + "_shard_" + std::to_string(i);
            std::filesystem::remove_all(db_path);
            rocksdb::Options options;
            options.create_if_missing = true;
            rocksdb::DB* db_raw;
            rocksdb::DB::Open(options, db_path, &db_raw);
            db_paths.push_back(db_path);

            auto service = std::make_unique<WatzletServiceImpl>(std::unique_ptr<rocksdb::DB>(db_raw), i, 3, num_watzlets, std::shared_ptr<RaftInterface>(), cluster.watzmann_endpoints);
            // For simplicity, cluster 1 shard i is leader, others are followers
            service->SetLeaderForTests(cluster_idx == 0);
            
            grpc::ServerBuilder builder;
            builder.AddListeningPort(addr, grpc::InsecureServerCredentials());
            builder.RegisterService(service.get());
            cluster.watzlet_servers.push_back(builder.BuildAndStart());
            
            // Register with all Watzmann in this cluster
            for (auto& wm : cluster.watzmann_services) {
                grpc::ServerContext ctx;
                RegisterRequest reg_req;
                reg_req.set_watzlet_id(i);
                reg_req.set_address(addr);
                reg_req.set_is_leader(cluster_idx == 0);
                RegisterResponse reg_resp;
                wm->Register(&ctx, &reg_req, &reg_resp);
            }
            cluster.watzlet_services.push_back(std::move(service));
        }

        // 3. Watzup
        for (int i = 0; i < num_watzup; ++i) {
            int port = 53000 + cluster_idx * 100 + i;
            std::string addr = "127.0.0.1:" + std::to_string(port);
            cluster.watzup_endpoints.push_back(addr);

            auto service = std::make_unique<WatzupProxyImpl>(cluster.cluster_id, global_config);
            grpc::ServerBuilder builder;
            builder.AddListeningPort(addr, grpc::InsecureServerCredentials());
            builder.RegisterService(service.get());
            cluster.watzup_servers.push_back(builder.BuildAndStart());
            cluster.watzup_services.push_back(std::move(service));
        }
    }

    void SetUp() override {
        // We'll define the GlobalConfig first so Watzup can use it
        global_config.set_prefix_len(3);
        for (int c = 0; c < 3; ++c) {
            auto* cc = global_config.add_clusters();
            cc->set_cluster_id(std::to_string(c + 1));
            cc->set_num_shards(5);
            for (int i = 0; i < 3; ++i) {
                cc->add_watzmann_endpoints("127.0.0.1:" + std::to_string(51000 + c * 100 + i));
            }
        }

        clusters.resize(3);
        for (int c = 0; c < 3; ++c) {
            clusters[c] = std::make_unique<FullCluster>();
            SetupCluster(*clusters[c], c, 3, 5, 2, global_config);
        }
    }

    void TearDown() override {
        for (auto& c : clusters) {
            if (!c) continue;
            for (auto& s : c->watzup_servers) s->Shutdown();
            for (auto& s : c->watzlet_servers) s->Shutdown();
            for (auto& s : c->watzmann_servers) s->Shutdown();
        }
        for (const auto& p : db_paths) std::filesystem::remove_all(p);
    }

    GlobalConfig global_config;
    std::vector<std::unique_ptr<FullCluster>> clusters;
    std::vector<std::string> db_paths;
};

/**
 * @brief Verifies basic end-to-end Put/Get through Watzup.
 *
 * Ensures that a write of a sharded key succeeds and that the value can be
 * retrieved via a Get from the same Watzup endpoint.
 */
TEST_F(WatzupIntegrationTest, BasicReadWrite) {
    std::string nearest_watzup = clusters[0]->watzup_endpoints[0];
    auto channel = grpc::CreateChannel(nearest_watzup, grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);

    // Put
    {
        WatzupPutRequest req;
        req.set_key("aaa1");
        req.set_value("val1");
        WatzupPutResponse resp;
        grpc::ClientContext ctx;
        auto s = stub->Put(&ctx, req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
    }

    // Get
    {
        WatzupGetRequest req;
        req.set_key("aaa1");
        WatzupGetResponse resp;
        grpc::ClientContext ctx;
        auto s = stub->Get(&ctx, req, &resp);
        ASSERT_TRUE(s.ok());
        ASSERT_EQ(resp.status().code(), Status::OK);
        ASSERT_EQ(resp.value(), "val1");
    }
}

/**
 * @brief Verifies Watzup’s ability to fail over to another cluster.
 *
 * Simulates a shard leader outage in one cluster, promotes a leader in a
 * different cluster, and verifies that Put/Get routed via Watzup succeed by
 * targeting the alternative cluster’s leader.
 */
TEST_F(WatzupIntegrationTest, FailoverToOtherCluster) {
    // Shard 0 for prefix "aaa" is in cluster 1 (leader) and clusters 2,3 (followers)
    // We turn down cluster 1's shard 0
    clusters[0]->watzlet_servers[0]->Shutdown();
    
    // We try to write through cluster 2's Watzup
    std::string cluster2_watzup = clusters[1]->watzup_endpoints[0];
    auto channel = grpc::CreateChannel(cluster2_watzup, grpc::InsecureChannelCredentials());
    auto stub = WatzupProxy::NewStub(channel);

    // Put should fail in cluster 1 but Watzup should NOT find a leader anywhere else if we only have one leader
    // Wait, the requirement says "forwarding to a different cluster". 
    // If a cluster has no leader for a shard, Watzup tries other clusters.
    // In our setup, ONLY cluster 1 had leaders. If it's down, Put will fail unless another cluster has a leader.
    
    // Let's promote cluster 2's shard 0 to leader
    clusters[1]->watzlet_services[0]->SetLeaderForTests(true);
    // Update cluster 2's Watzmann
    for (auto& wm : clusters[1]->watzmann_services) {
        grpc::ServerContext ctx;
        RegisterRequest reg_req;
        reg_req.set_watzlet_id(0);
        reg_req.set_address(clusters[1]->watzlet_endpoints[0]);
        reg_req.set_is_leader(true);
        RegisterResponse reg_resp;
        wm->Register(&ctx, &reg_req, &reg_resp);
    }

    // Now Put "aaa1" (shard 0) through cluster 1's Watzup (which has its own shard 0 down)
    std::string cluster1_watzup = clusters[0]->watzup_endpoints[0];
    auto channel1 = grpc::CreateChannel(cluster1_watzup, grpc::InsecureChannelCredentials());
    auto stub1 = WatzupProxy::NewStub(channel1);

    WatzupPutRequest preq;
    preq.set_key("aaa1");
    preq.set_value("val_cross");
    WatzupPutResponse presp;
    grpc::ClientContext pctx;
    auto ps = stub1->Put(&pctx, preq, &presp);
    ASSERT_TRUE(ps.ok());
    ASSERT_EQ(presp.status().code(), Status::OK);

    // Verify it's in cluster 2
    WatzupGetRequest greq;
    greq.set_key("aaa1");
    WatzupGetResponse gresp;
    grpc::ClientContext gctx;
    auto gs = stub1->Get(&gctx, greq, &gresp);
    ASSERT_TRUE(gs.ok());
    ASSERT_EQ(gresp.status().code(), Status::OK);
    ASSERT_EQ(gresp.value(), "val_cross");
}

} // namespace watzdb
