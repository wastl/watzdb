#include "tests/status/status_test.h"
#include <httplib.h>
#include <prometheus/counter.h>
#include <nlohmann/json.hpp>
#include "services/common/http/http_server.h"
#include "services/common/status/status_http_module.h"
#include "services/common/status/system_module.h"
#include "services/common/status/threads_module.h"
#include "services/common/status/raft_module.h"
#include "services/common/monitoring/prometheus_http_module.h"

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

/**
 * @brief Verifies basic status HTTP server behavior and a custom module.
 *
 * Ensures the root URL redirects to /status, that a custom StatusModule can be
 * registered and serves both HTML and JSON correctly, and that module data
 * updates are invoked.
 */
TEST_F(StatusTestBase, BasicServerTest) {
    config_.set_port(8081);
    HttpServer server("Test Status", config_);
    auto status_pages = std::make_shared<StatusHttpModule>("Test Status");
    
    auto mod = std::make_shared<MockModule>();
    status_pages->AddModule(mod);
    server.RegisterModule(status_pages);
    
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

/**
 * @brief Verifies that multiple modules can be added and served.
 */
TEST_F(StatusTestBase, MultipleModulesTest) {
    config_.set_port(8082);
    HttpServer server("Test Status", config_);
    auto status_pages = std::make_shared<StatusHttpModule>("Test Status");
    
    auto mod1 = std::make_shared<MockModule>();
    auto mod2 = std::make_shared<MockModule>();
    // We can't easily change ID of MockModule without making it configurable, 
    // but for this test we just want to see if multiple can be added.
    status_pages->AddModule(mod1);
    status_pages->AddModule(mod2);
    server.RegisterModule(status_pages);
    
    server.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    httplib::Client cli("localhost", 8082);
    auto res = cli.Get("/mock");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    
    server.Stop();
}

/**
 * @brief Verifies that built-in modules (System, Threads, Raft) serve expected content.
 */
TEST_F(StatusTestBase, BuiltinModulesServeCorrectContent) {
    config_.set_port(8083);
    HttpServer server("Test Status", config_);
    auto status_pages = std::make_shared<StatusHttpModule>("Test Status");
    
    auto sys = std::make_shared<SystemStatusModule>(config_);
    auto thr = std::make_shared<ThreadsStatusModule>();
    auto raft = std::make_shared<RaftStatusModule>();
    
    status_pages->AddModule(sys);
    status_pages->AddModule(thr);
    status_pages->AddModule(raft);
    server.RegisterModule(status_pages);
    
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

/**
 * @brief Verifies that the Prometheus metrics endpoint is exposed and CORS headers are present.
 */
TEST_F(StatusTestBase, MetricsEndpointTest) {
    config_.set_port(8084);
    HttpServer server("Test Status", config_);
    
    auto registry = std::make_shared<prometheus::Registry>();
    auto& counter_family = prometheus::BuildCounter()
        .Name("test_counter")
        .Help("A test counter")
        .Register(*registry);
    auto& counter = counter_family.Add({});
    counter.Increment();
    
    server.RegisterModule(std::make_shared<PrometheusHttpModule>(registry));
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
