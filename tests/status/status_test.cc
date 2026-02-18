#include "tests/status/status_test.h"
#include <httplib.h>
#include <prometheus/counter.h>
#include <nlohmann/json.hpp>
#include "services/common/status/system_module.h"
#include "services/common/status/threads_module.h"
#include "services/common/status/raft_module.h"

namespace watzdb {

class MockModule : public StatusModule {
public:
    std::string GetModuleName() const override { return "Mock Module"; }
    std::string GetModuleId() const override { return "mock"; }
    std::string GetHtml() override { return "<div>Mock HTML</div>"; }
    std::string GetJson() override { return "{\"key\": \"value\"}"; }
    void UpdateData() override { updated_ = true; }
    
    bool updated_ = false;
};

TEST_F(StatusTestBase, BasicServerTest) {
    config_.set_port(8081);
    StatusServerBase server("Test Status", config_);
    
    auto mod = std::make_shared<MockModule>();
    server.AddModule(mod);
    
    server.Start();
    
    // Give it a moment to start
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    httplib::Client cli("localhost", 8081);
    
    // Test redirect
    auto res = cli.Get("/");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 302);
    EXPECT_EQ(res->get_header_value("Location"), "/status");
    
    // Test HTML module
    res = cli.Get("/mock");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_TRUE(res->body.find("Mock HTML") != std::string::npos);
    EXPECT_TRUE(mod->updated_);
    
    // Test JSON module
    res = cli.Get("/mock", {{"Accept", "application/json"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value("Content-Type"), "application/json");
    auto json = nlohmann::json::parse(res->body);
    EXPECT_EQ(json["key"], "value");
    
    server.Stop();
}

TEST_F(StatusTestBase, MultipleModulesTest) {
    config_.set_port(8082);
    StatusServerBase server("Test Status", config_);
    
    auto mod1 = std::make_shared<MockModule>();
    auto mod2 = std::make_shared<MockModule>();
    // We can't easily change ID of MockModule without making it configurable, 
    // but for this test we just want to see if multiple can be added.
    server.AddModule(mod1);
    server.AddModule(mod2);
    
    server.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    httplib::Client cli("localhost", 8082);
    auto res = cli.Get("/mock");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    
    server.Stop();
}

TEST_F(StatusTestBase, BuiltinModulesServeCorrectContent) {
    config_.set_port(8083);
    StatusServerBase server("Test Status", config_);
    
    auto sys = std::make_shared<SystemStatusModule>(config_);
    auto thr = std::make_shared<ThreadsStatusModule>();
    auto raft = std::make_shared<RaftStatusModule>();
    
    server.AddModule(sys);
    server.AddModule(thr);
    server.AddModule(raft);
    
    server.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    httplib::Client cli("localhost", 8083);
    // System
    auto res = cli.Get("/status");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("Process Information"), std::string::npos);
    
    // Threads
    res = cli.Get("/threads");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("Thread Overview"), std::string::npos);
    
    // Raft
    res = cli.Get("/raft");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->body.find("RAFT Overview"), std::string::npos);
    
    server.Stop();
}

TEST_F(StatusTestBase, MetricsEndpointTest) {
    config_.set_port(8084);
    StatusServerBase server("Test Status", config_);
    
    auto registry = std::make_shared<prometheus::Registry>();
    auto& counter_family = prometheus::BuildCounter()
        .Name("test_counter")
        .Help("A test counter")
        .Register(*registry);
    auto& counter = counter_family.Add({});
    counter.Increment();
    
    server.SetRegistry(registry);
    server.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    httplib::Client cli("localhost", 8084);
    auto res = cli.Get("/metrics");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Origin"), "*");
    EXPECT_NE(res->body.find("test_counter 1"), std::string::npos);
    
    server.Stop();
}

} // namespace watzdb
