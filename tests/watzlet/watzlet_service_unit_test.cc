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

class WatzletMockTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path = "/tmp/watzlet_mock_test_db_" + std::to_string(rand());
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
        
        service = std::make_unique<WatzletServiceImpl>(std::move(db), 1, 3, 5, std::move(mock_stub), 0);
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
 * @brief Verifies that a leader Watzlet triggers periodic registration with Watzmann.
 */
TEST_F(WatzletMockTest, RegisterCall) {
    ON_CALL(*mock_raft, IsLeader()).WillByDefault(Return(true));
    RegisterWatzletResponse resp;
    resp.mutable_status()->set_code(Status::OK);

    EXPECT_CALL(*mock_watzmann, RegisterWatzlet(_, _, _))
        .WillRepeatedly(DoAll(SetArgPointee<2>(resp), Return(grpc::Status::OK)));

    service->SetLeaderForTests(true);
    service->TriggerReport();
    
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

/**
 * @brief Verifies Put returns a redirect when Watzlet is not leader for the shard.
 */
TEST_F(WatzletMockTest, RaftLeaderCheck) {
    // When not leader, Put should return LEADER_REDIRECT with optional leader hint
    EXPECT_CALL(*mock_raft, IsLeader()).WillRepeatedly(Return(false));
    
    // Key that maps to shard 1
    // prefix length 3, num_shards 5
    std::string test_key = "aaa";
    auto maps_to_shard = [&](const std::string& k){
        std::string pref = k.substr(0, 3);
        size_t h = std::hash<std::string>{}(pref);
        return (int32_t)(h % 5) == 1;
    };
    while(!maps_to_shard(test_key)) {
        test_key[0]++;
    }

    PutRequest preq;
    preq.set_key(test_key);
    preq.mutable_value()->set_content("val1");
    PutResponse presp;
    grpc::CallbackServerContext ctx;
    
    service->Put(&ctx, &preq, &presp);
    EXPECT_EQ(presp.status().code(), Status::LEADER_REDIRECT);
}

/**
 * @brief Verifies that a role change to leader triggers a registration report.
 */
TEST_F(WatzletMockTest, RoleChangeTriggersReport) {
    std::function<void(nuraft::srv_role)> role_callback;
    
    // Capture the callback when it is set
    EXPECT_CALL(*mock_raft, SetRoleChangeCallback(_))
        .WillOnce(::testing::SaveArg<0>(&role_callback));
        
    // Reset the service to trigger SetRaftNode again (or just call it manually)
    service->SetRaftNode(mock_raft.get());
    
    ASSERT_TRUE(role_callback != nullptr);
    
    RegisterWatzletResponse resp;
    resp.mutable_status()->set_code(Status::OK);
    
    // Expect registration when the callback is invoked
    EXPECT_CALL(*mock_watzmann, RegisterWatzlet(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(resp), Return(grpc::Status::OK)));
        
    // Trigger role change
    role_callback(nuraft::srv_role::leader);
    
    // Small sleep to allow reporting thread to pick it up
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

} // namespace watzdb
