#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzmann/watzmann_service.h"
#include "mocks.h"

namespace watzdb {

using ::testing::Return;

class WatzmannUnitTest : public ::testing::Test {
protected:
    void SetUp() override {
        // null raft means it will call ApplyRegister directly for testing
        service = std::make_unique<WatzmannServiceImpl>(3, 5, nullptr);
    }

    std::shared_ptr<MockRaftServer> mock_raft;
    std::unique_ptr<WatzmannServiceImpl> service;
};

TEST_F(WatzmannUnitTest, RegisterAndLookupWatzlet) {
    grpc::ServerContext context;
    RegisterWatzletRequest req;
    req.set_watzlet_id(1);
    req.set_address("127.0.0.1:5001");
    req.set_is_leader(true);
    req.set_num_keys(100);
    req.set_data_size(1000);
    RegisterWatzletResponse resp;

    auto status = service->RegisterWatzlet(&context, &req, &resp);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(resp.status().code(), Status::OK);

    // Now lookup a key that should map to shard 1? 
    // We need to find a key that maps to shard 1.
    // Hash is on prefix of length 3.
    
    auto get_shard = [&](const std::string& key) {
        std::string prefix = key.substr(0, 3);
        return (std::hash<std::string>{}(prefix) % 5);
    };

    std::string key = "abc";
    while (get_shard(key) != 1) {
        key[0]++;
    }

    LookupRequest lreq;
    lreq.set_key(key);
    LookupResponse lresp;
    grpc::ServerContext lcontext;
    
    status = service->Lookup(&lcontext, &lreq, &lresp);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(lresp.status().code(), Status::OK);
    EXPECT_EQ(lresp.shard_id(), 1);
    EXPECT_EQ(lresp.leader_address(), "127.0.0.1:5001");
}

TEST_F(WatzmannUnitTest, ShortKeyLookup) {
    grpc::ServerContext context;
    RegisterWatzletRequest req;
    req.set_watzlet_id(2);
    req.set_address("127.0.0.1:5002");
    req.set_is_leader(true);
    RegisterWatzletResponse resp;
    service->RegisterWatzlet(&context, &req, &resp);

    // Key shorter than prefix_len (3)
    std::string short_key = "a";
    auto get_shard = [&](const std::string& key) {
        return (std::hash<std::string>{}(key) % 5);
    };
    
    // Find a short key that hashes to shard 2
    while (get_shard(short_key) != 2) {
        short_key[0]++;
    }

    LookupRequest lreq;
    lreq.set_key(short_key);
    LookupResponse lresp;
    grpc::ServerContext lcontext;
    
    auto status = service->Lookup(&lcontext, &lreq, &lresp);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(lresp.status().code(), Status::OK);
    EXPECT_EQ(lresp.shard_id(), 2);
    EXPECT_EQ(lresp.leader_address(), "127.0.0.1:5002");
}

TEST_F(WatzmannUnitTest, RegisterWatzup) {
    grpc::ServerContext context;
    RegisterWatzupRequest req;
    req.set_watzup_id(1);
    req.set_address("127.0.0.1:6001");
    RegisterWatzupResponse resp;

    auto status = service->RegisterWatzup(&context, &req, &resp);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(resp.status().code(), Status::OK);
    
    auto watzups = service->GetWatzups();
    EXPECT_EQ(watzups.size(), 1);
    EXPECT_EQ(watzups["1"].address, "127.0.0.1:6001");
}

TEST_F(WatzmannUnitTest, MultipleWatzlets) {
    // Register leader for shard 1
    {
        RegisterWatzletRequest req;
        req.set_watzlet_id(1);
        req.set_address("addr1");
        req.set_is_leader(true);
        RegisterWatzletResponse resp;
        grpc::ServerContext ctx;
        service->RegisterWatzlet(&ctx, &req, &resp);
    }
    // Register follower for shard 1
    {
        RegisterWatzletRequest req;
        req.set_watzlet_id(1);
        req.set_address("addr2");
        req.set_is_leader(false);
        RegisterWatzletResponse resp;
        grpc::ServerContext ctx;
        service->RegisterWatzlet(&ctx, &req, &resp);
    }

    auto get_shard = [&](const std::string& key) {
        std::string prefix = key.substr(0, 3);
        return (std::hash<std::string>{}(prefix) % 5);
    };
    std::string key = "abc";
    while (get_shard(key) != 1) { key[0]++; }

    LookupRequest lreq;
    lreq.set_key(key);
    LookupResponse lresp;
    grpc::ServerContext lctx;
    service->Lookup(&lctx, &lreq, &lresp);

    EXPECT_EQ(lresp.status().code(), Status::OK);
    EXPECT_EQ(lresp.leader_address(), "addr1");
    ASSERT_EQ(lresp.follower_addresses_size(), 1);
    EXPECT_EQ(lresp.follower_addresses(0), "addr2");
}

TEST_F(WatzmannUnitTest, NotLeaderFails) {
    mock_raft = std::make_shared<MockRaftServer>();
    service = std::make_unique<WatzmannServiceImpl>(3, 5, mock_raft);

    EXPECT_CALL(*mock_raft, is_leader()).WillRepeatedly(Return(false));

    grpc::ServerContext context;
    RegisterWatzletRequest req;
    req.set_address("addr1");
    RegisterWatzletResponse resp;

    auto status = service->RegisterWatzlet(&context, &req, &resp);
    EXPECT_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
    EXPECT_EQ(resp.status().code(), Status::NOT_LEADER);

    RegisterWatzupRequest wreq;
    wreq.set_watzup_id(1);
    RegisterWatzupResponse wresp;
    status = service->RegisterWatzup(&context, &wreq, &wresp);
    EXPECT_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
    EXPECT_EQ(wresp.status().code(), Status::NOT_LEADER);
}

} // namespace watzdb
