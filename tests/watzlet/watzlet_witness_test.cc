#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzlet/watzlet_service.h"
#include "tests/common/mocks.h"
#include "rocksdb/db.h"
#include <filesystem>

namespace watzdb {

using ::testing::_;
using ::testing::Return;
using ::testing::DoAll;
using ::testing::SetArgPointee;

class WatzletWitnessMockTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path = "/tmp/watzlet_witness_mock_test_db_" + std::to_string(rand());
        rocksdb::Options options;
        options.create_if_missing = true;
        rocksdb::DB* db_raw;
        rocksdb::DB::Open(options, db_path, &db_raw);
        db.reset(db_raw);
        
        raft::RaftConfig raft_cfg;
        raft_cfg.node_id = 1;
        raft_cfg.endpoint = "127.0.0.1:5001";
        mock_raft = std::make_shared<MockRaftNode>(raft_cfg);
        auto mock_stub = std::make_unique<MockWatzmannStub>();
        mock_watzmann = mock_stub.get();
        
        // Create as WITNESS
        service = std::make_unique<WatzletServiceImpl>(std::move(db), 1, 3, 5, std::move(mock_stub), 0, WatzletConfig::WITNESS);
        service->SetRaftNode(mock_raft.get());
        service->SetRpcPort(5001);
    }

    void TearDown() override {
        service.reset();
        std::filesystem::remove_all(db_path);
    }

    std::string db_path;
    std::unique_ptr<rocksdb::DB> db;
    MockWatzmannStub* mock_watzmann;
    std::shared_ptr<MockRaftNode> mock_raft;
    std::unique_ptr<WatzletServiceImpl> service;
};

/**
 * @brief Verifies that a Watzlet in WITNESS mode always redirects data operations to a leader.
 */
TEST_F(WatzletWitnessMockTest, WitnessAlwaysRedirects) {
    // Even if RAFT says we are leader, a Witness should still redirect for data operations.
    ON_CALL(*mock_raft, isLeader()).WillByDefault(Return(true));
    
    std::string test_key = "aaa"; // maps to shard 1
    
    // Put should redirect
    {
        PutRequest req; req.set_key(test_key); req.mutable_value()->set_content("v");
        PutResponse resp; grpc::CallbackServerContext ctx;
        service->Put(&ctx, &req, &resp);
        EXPECT_EQ(resp.status().code(), Status::LEADER_REDIRECT);
    }

    // Get should redirect
    {
        GetRequest req; req.set_key(test_key);
        GetResponse resp; grpc::CallbackServerContext ctx;
        service->Get(&ctx, &req, &resp);
        EXPECT_EQ(resp.status().code(), Status::LEADER_REDIRECT);
    }
}

/**
 * @brief Verifies that a Watzlet correctly reports its WITNESS role during registration with Watzmann.
 */
TEST_F(WatzletWitnessMockTest, WitnessRegistrationRole) {
    // Verify that witness reports correct role string
    RegisterWatzletResponse resp;
    resp.mutable_status()->set_code(Status::OK);

    EXPECT_CALL(*mock_watzmann, RegisterWatzlet(_, _, _))
        .WillRepeatedly(DoAll(SetArgPointee<2>(resp), [](grpc::ClientContext* context, const RegisterWatzletRequest& request, RegisterWatzletResponse* response){
            EXPECT_EQ(request.role(), "WITNESS");
            return grpc::Status::OK;
        }));

    service->TriggerReport();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

} // namespace watzdb
