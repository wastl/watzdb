#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzmann/watzmann_service.h"
#include "services/watzmann/watzmann_raft.h"

namespace watzdb {

class WatzmannRaftIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        for (int i = 0; i < 3; ++i) {
            int port = 50161 + i;
            int r_port = 60161 + i;
            std::string endpoint = "127.0.0.1:" + std::to_string(r_port);
            
            auto sm = nuraft::cs_new<WatzmannStateMachine>(nullptr, nullptr);
            auto smgr = nuraft::cs_new<WatzmannStateManager>(i + 1, endpoint);
            if (i == 0) {
                // Pre-populate config with itself for node 0
                auto initial_config = nuraft::cs_new<nuraft::cluster_config>();
                initial_config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, endpoint));
                smgr->save_config(*initial_config);
            }
            
            nuraft::raft_params params;
            params.heart_beat_interval_ = 100;
            params.election_timeout_lower_bound_ = 200;
            params.election_timeout_upper_bound_ = 400;

            nuraft::ptr<nuraft::rpc_listener> null_listener;
            nuraft::ptr<nuraft::logger> null_logger;
            nuraft::ptr<nuraft::rpc_client_factory> null_factory;
            nuraft::ptr<nuraft::delayed_task_scheduler> null_scheduler;

            auto ctx = nuraft::cs_new<nuraft::context>(
                (nuraft::ptr<nuraft::state_mgr>&)smgr,
                (nuraft::ptr<nuraft::state_machine>&)sm,
                (nuraft::ptr<nuraft::rpc_listener>&)null_listener,
                (nuraft::ptr<nuraft::logger>&)null_logger,
                (nuraft::ptr<nuraft::rpc_client_factory>&)null_factory,
                (nuraft::ptr<nuraft::delayed_task_scheduler>&)null_scheduler,
                params);

            auto raft = nuraft::cs_new<nuraft::raft_server>(ctx.get());
            
            // Initial node needs to bootstrap
            if (i == 0) {
                // Actually in NuRaft, we can just use the config we provide in state manager.
                // If it's the only one, it will become leader.
            } else {
                // Add to cluster
                // Wait for leader to be available on rafts[0]
                int retries = 0;
                while (!rafts[0]->is_leader() && retries < 100) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    retries++;
                }
                rafts[0]->add_srv(nuraft::srv_config(i + 1, endpoint));
            }

            auto service = std::make_unique<WatzmannServiceImpl>(3, 5, raft, nullptr);
            sm->set_service(service.get());
            
            grpc::ServerBuilder builder;
            builder.AddListeningPort("127.0.0.1:" + std::to_string(port), grpc::InsecureServerCredentials());
            builder.RegisterService(static_cast<WatzletRegistry::Service*>(service.get()));
            
            auto server = builder.BuildAndStart();
            
            rafts.push_back(raft);
            services.push_back(std::move(service));
            servers.push_back(std::move(server));
            state_machines.push_back(sm);
        }
        
        // Wait for election
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }

    void TearDown() override {
        for (auto& s : servers) s->Shutdown();
    }

    std::vector<nuraft::ptr<nuraft::raft_server>> rafts;
    std::vector<std::unique_ptr<WatzmannServiceImpl>> services;
    std::vector<std::unique_ptr<grpc::Server>> servers;
    std::vector<nuraft::ptr<WatzmannStateMachine>> state_machines;
};

TEST_F(WatzmannRaftIntegrationTest, ReplicatesRegistration) {
    // Find leader
    int leader_idx = -1;
    for (int i = 0; i < 3; ++i) {
        if (rafts[i]->is_leader()) {
            leader_idx = i;
            break;
        }
    }
    ASSERT_NE(leader_idx, -1);

    // Register with leader
    grpc::ClientContext ctx;
    RegisterRequest req;
    req.set_watzlet_id(0);
    req.set_address("watzlet-0:50051");
    req.set_is_leader(true);
    RegisterResponse resp;
    
    auto status = services[leader_idx]->Register(nullptr, &req, &resp);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(resp.status().code(), Status::OK);

    // Wait for replication
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Check all nodes
    for (int i = 0; i < 3; ++i) {
        auto watzlets = services[i]->GetWatzlets();
        ASSERT_EQ(watzlets.count(0), 1);
        ASSERT_EQ(watzlets[0].address, "watzlet-0:50051");
    }
}

} // namespace watzdb
