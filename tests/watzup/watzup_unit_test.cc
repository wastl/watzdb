#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzup/watzup_service.h"
#include "tests/common/mocks.h"
#include "config.pb.h"

namespace watzdb {

using ::testing::_;
using ::testing::Return;
using ::testing::DoAll;
using ::testing::SetArgPointee;

class WatzupMockTest : public ::testing::Test {
protected:
    void SetUp() override {
        GlobalConfig config;
        config.set_prefix_len(3);
        auto* cluster = config.add_clusters();
        auto* wm = cluster->add_watzmann();
        wm->mutable_rpc()->set_port(5001);
        wm->mutable_web()->set_port(8001);
        wm->mutable_prometheus()->set_port(9001);
        
        service = std::make_unique<WatzupProxyImpl>(0, config);
        
        auto mock_w_stub = std::make_unique<MockWatzmannStub>();
        mock_watzmann = mock_w_stub.get();
        service->SetWatzmannStub(0, std::move(mock_w_stub));
    }

    MockWatzmannStub* mock_watzmann;
    std::unique_ptr<WatzupProxyImpl> service;
};

TEST_F(WatzupMockTest, RegisterCall) {
    RegisterWatzupResponse resp;
    resp.mutable_status()->set_code(Status::OK);

    EXPECT_CALL(*mock_watzmann, RegisterWatzup(_, _, _))
        .WillRepeatedly(DoAll(SetArgPointee<2>(resp), Return(grpc::Status::OK)));

    service->TriggerReport();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

TEST_F(WatzupMockTest, Forwarding) {
    // 1. Mock Lookup
    LookupResponse lresp;
    lresp.mutable_status()->set_code(Status::OK);
    lresp.set_shard_id(1);
    lresp.set_leader_address("127.0.0.1:7001");
    
    EXPECT_CALL(*mock_watzmann, Lookup(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(lresp), Return(grpc::Status::OK)));
        
    // 2. Mock Watzlet
    auto mock_let_stub = std::make_unique<MockWatzletStub>();
    PutResponse presp;
    presp.mutable_status()->set_code(Status::OK);
    EXPECT_CALL(*mock_let_stub, Put(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(presp), Return(grpc::Status::OK)));
        
    service->SetWatzletStub(0, "127.0.0.1:7001", std::move(mock_let_stub));
    
    // 3. Call Put
    WatzupPutRequest preq;
    preq.set_key("abc123");
    preq.set_value("val1");
    WatzupPutResponse presp_out;
    grpc::ServerContext ctx;
    
    auto status = service->Put(&ctx, &preq, &presp_out);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(presp_out.status().code(), Status::OK);
}

} // namespace watzdb
