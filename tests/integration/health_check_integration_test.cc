#include <gtest/gtest.h>
#include "tests/integration/test_utils.h"

namespace watzdb {

class HealthCheckTest : public ::testing::Test {
protected:
    void SetUp() override {
        InProcessCluster::ClusterOptions options;
        options.num_watzmann = 1;
        options.num_shards = 1;
        options.watzlets_per_shard = 1;
        options.num_watzup = 1;
        options.base_port = 50171;
        options.base_dir = "/tmp/health_test";
        options.use_raft = false;
        
        cluster = std::make_unique<InProcessCluster>(options);
        cluster->Start();
    }

    std::unique_ptr<InProcessCluster> cluster;
};

/**
 * @brief Verifies the health check mechanism for Watzlet.
 */
TEST_F(HealthCheckTest, WatzletIsHealthy) {
    EXPECT_TRUE(cluster->GetWatzlet(0, 0, 0)->IsHealthy());
}

/**
 * @brief Verifies the health check mechanism for Watzup.
 */
TEST_F(HealthCheckTest, WatzupIsHealthy) {
    EXPECT_TRUE(cluster->GetWatzup(0, 0)->IsHealthy());
}

/**
 * @brief Verifies the health check mechanism for Watzmann.
 */
TEST_F(HealthCheckTest, WatzmannIsHealthy) {
    EXPECT_TRUE(cluster->GetWatzmann(0, 0)->IsHealthy());
}

} // namespace watzdb
