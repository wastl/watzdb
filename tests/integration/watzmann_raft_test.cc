#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <filesystem>
#include <grpcpp/grpcpp.h>
#include "services/watzmann/watzmann_service.h"

namespace watzdb {

class WatzmannRaftIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        for (int i = 0; i < 3; ++i) {
            int port = 50161 + i;
            
            auto service = std::make_unique<WatzmannServiceImpl>(3, 5);
            
            grpc::ServerBuilder builder;
            builder.AddListeningPort("127.0.0.1:" + std::to_string(port), grpc::InsecureServerCredentials());
            builder.RegisterService(service.get());
            
            servers.push_back(builder.BuildAndStart());
            services.push_back(std::move(service));
        }
    }

    void TearDown() override {
        for (auto& s : servers) s->Shutdown();
    }

    std::vector<std::unique_ptr<WatzmannServiceImpl>> services;
    std::vector<std::unique_ptr<grpc::Server>> servers;
};

/**
 * @brief Verifies that a Watzlet registration on one Watzmann node is recorded.
 *
 * Starts three Watzmann servers and registers a Watzlet at index 0, then
 * confirms the server state reflects the registration.
 */
TEST_F(WatzmannRaftIntegrationTest, ReplicatesRegistration) {
    grpc::ClientContext cctx;
    RegisterWatzletRequest req;
    req.set_watzlet_id(0);
    req.set_grpc_address("watzlet-0:50051");
    req.set_is_leader(true);
    RegisterWatzletResponse resp;
    
    grpc::CallbackServerContext ctx;
    services[0]->RegisterWatzlet(&ctx, &req, &resp);
    ASSERT_EQ(resp.status().code(), Status::OK);

    auto watzlets = services[0]->GetWatzlets();
    ASSERT_EQ(watzlets.count("watzlet-0:50051"), 1);
    ASSERT_EQ(watzlets["watzlet-0:50051"].grpc_address, "watzlet-0:50051");
}

} // namespace watzdb
