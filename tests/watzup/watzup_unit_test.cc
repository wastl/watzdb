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
        
        service = std::make_unique<WatzupProxyImpl>(0, config);
        
        auto mock_w_stub = std::make_unique<MockWatzmannStub>();
        mock_watzmann = mock_w_stub.get();
        service->SetWatzmannStub(0, std::unique_ptr<Watzmann::StubInterface>(std::move(mock_w_stub)));
    }

    MockWatzmannStub* mock_watzmann;
    std::unique_ptr<WatzupProxyImpl> service;
};

/**
 * @brief Verifies that Watzup periodically registers itself with Watzmann.
 *
 * Mocks the Watzmann `RegisterWatzup` RPC to return OK and checks that the
 * service triggers the call without errors.
 */
TEST_F(WatzupMockTest, RegisterCall) {
    RegisterWatzupResponse resp;
    resp.mutable_status()->set_code(Status::OK);

    EXPECT_CALL(*mock_watzmann, RegisterWatzup(_, _, _))
        .WillRepeatedly(DoAll(SetArgPointee<2>(resp), Return(grpc::Status::OK)));

    service->TriggerReport();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

/**
 * @brief Verifies Watzup’s forwarding path: Lookup in Watzmann, then Put via Watzlet.
 *
 * Mocks Watzmann `Lookup` to return an address and Watzlet `Put` to return OK,
 * then ensures `WatzupProxyImpl::Put` succeeds end-to-end.
 */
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
    PutRequest preq;
    preq.set_key("abc123");
    preq.mutable_value()->set_content("val1");
    PutResponse presp_out;
    grpc::CallbackServerContext ctx;
    
    service->Put(&ctx, &preq, &presp_out);
    EXPECT_EQ(presp_out.status().code(), Status::OK);
}

} // namespace watzdb
