#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "services/watzup/watzup_service.h"
#include "services/watzup/watzup_rest_service.h"
#include "tests/common/mocks.h"
#include <httplib.h>

namespace watzdb {

using ::testing::_;
using ::testing::Return;
using ::testing::DoAll;
using ::testing::SetArgPointee;

class WatzupRestTest : public ::testing::Test {
protected:
    void SetUp() override {
        GlobalConfig config;
        config.set_prefix_len(3);
        auto* cluster = config.add_clusters();
        auto* wm = cluster->add_watzmann();
        wm->mutable_rpc()->set_port(5001);
        
        service = std::make_unique<WatzupProxyImpl>(0, config);
        
        auto mock_w_stub = std::make_unique<MockWatzmannStub>();
        mock_watzmann = mock_w_stub.get();
        service->SetWatzmannStub(0, std::unique_ptr<Watzmann::StubInterface>(std::move(mock_w_stub)));

        rest_service = std::make_unique<WatzupRestService>(service.get());
        
        server = std::make_unique<httplib::Server>();
        rest_service->RegisterRoutes(server.get());
        
        // Use a random port for testing
        int port = server->bind_to_any_port("127.0.0.1");
        base_url = "http://127.0.0.1:" + std::to_string(port);
        
        server_thread = std::thread([this]() {
            server->listen_after_bind();
        });
    }

    void TearDown() override {
        server->stop();
        if (server_thread.joinable()) server_thread.join();
    }

    MockWatzmannStub* mock_watzmann;
    std::unique_ptr<WatzupProxyImpl> service;
    std::unique_ptr<WatzupRestService> rest_service;
    std::unique_ptr<httplib::Server> server;
    std::thread server_thread;
    std::string base_url;
};

/**
 * @brief Verifies Watzup REST API Put/Get/Delete and CORS behavior with mocked backends.
 *
 * Mocks Watzmann `Lookup` and Watzlet `Put/Get/Delete` to exercise the REST layer:
 * - PUT stores content and returns 200
 * - GET returns the stored content with correct Content-Type and charset
 * - DELETE returns 204
 * - OPTIONS returns appropriate CORS headers
 */
TEST_F(WatzupRestTest, PutGetDelete) {
    // 1. Mock Lookup for Put
    LookupResponse lresp;
    lresp.mutable_status()->set_code(Status::OK);
    lresp.set_leader_address("127.0.0.1:7001");
    
    EXPECT_CALL(*mock_watzmann, Lookup(_, _, _))
        .WillRepeatedly(DoAll(SetArgPointee<2>(lresp), Return(grpc::Status::OK)));
        
    auto mock_let_stub = std::make_unique<MockWatzletStub>();
    auto* mock_let = mock_let_stub.get();
    service->SetWatzletStub(0, "127.0.0.1:7001", std::move(mock_let_stub));

    // Test PUT
    PutResponse presp;
    presp.mutable_status()->set_code(Status::OK);
    EXPECT_CALL(*mock_let, Put(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(presp), Return(grpc::Status::OK)));

    httplib::Client cli(base_url);
    auto res = cli.Put("/api/v1/testkey", "testcontent", "text/plain");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);

    // Test GET
    GetResponse gresp;
    gresp.mutable_status()->set_code(Status::OK);
    gresp.mutable_value()->set_content("testcontent");
    gresp.mutable_value()->set_content_type(Value::TEXT);
    gresp.mutable_value()->set_charset(Value::UTF8);
    EXPECT_CALL(*mock_let, Get(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(gresp), Return(grpc::Status::OK)));

    res = cli.Get("/api/v1/testkey");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->body, "testcontent");
    EXPECT_EQ(res->get_header_value("Content-Type"), "text/plain; charset=UTF-8");

    // Test DELETE
    DeleteResponse dresp;
    dresp.mutable_status()->set_code(Status::OK);
    EXPECT_CALL(*mock_let, Delete(_, _, _))
        .WillOnce(DoAll(SetArgPointee<2>(dresp), Return(grpc::Status::OK)));

    res = cli.Delete("/api/v1/testkey");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 204);

    // Test OPTIONS for CORS
    res = cli.Options("/api/v1/testkey");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 204);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Origin"), "*");
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Methods"), "PUT, GET, DELETE, OPTIONS");
}

} // namespace watzdb
