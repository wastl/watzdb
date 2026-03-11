#include <gtest/gtest.h>
#include "services/common/config/config_utils.h"
#include "config.pb.h"

namespace watzdb {

class ConfigUtilsTest : public ::testing::Test {
protected:
    GlobalConfig CreateSampleConfig() {
        GlobalConfig config;
        config.set_prefix_len(2);
        
        auto* cluster = config.add_clusters();
        
        auto* watzmann = cluster->add_watzmann();
        watzmann->mutable_rpc()->set_port(50001);
        watzmann->set_hostname("host1");
        
        auto* shard = cluster->add_shards();
        auto* watzlet = shard->add_watzlet();
        watzlet->mutable_rpc()->set_port(50101);
        
        auto* watzup = cluster->add_watzup();
        watzup->mutable_rpc()->set_port(50201);
        
        return config;
    }
};

/**
 * @brief Verifies that a minimally valid GlobalConfig passes validation.
 */
TEST_F(ConfigUtilsTest, ValidateConfigValid) {
    GlobalConfig config = CreateSampleConfig();
    EXPECT_TRUE(ConfigUtils::ValidateConfig(config).ok());
}

/**
 * @brief Verifies that invalid prefix_len fails validation.
 */
TEST_F(ConfigUtilsTest, ValidateConfigInvalidPrefix) {
    GlobalConfig config = CreateSampleConfig();
    config.set_prefix_len(0);
    EXPECT_FALSE(ConfigUtils::ValidateConfig(config).ok());
}

/**
 * @brief Verifies that a config without clusters fails validation.
 */
TEST_F(ConfigUtilsTest, ValidateConfigNoClusters) {
    GlobalConfig config;
    config.set_prefix_len(2);
    EXPECT_FALSE(ConfigUtils::ValidateConfig(config).ok());
}

/**
 * @brief Verifies that a cluster without Watzmann entries fails validation.
 */
TEST_F(ConfigUtilsTest, ValidateConfigNoWatzmann) {
    GlobalConfig config = CreateSampleConfig();
    config.mutable_clusters(0)->clear_watzmann();
    EXPECT_FALSE(ConfigUtils::ValidateConfig(config).ok());
}

/**
 * @brief Verifies that a cluster without Watzlet entries fails validation.
 */
TEST_F(ConfigUtilsTest, ValidateConfigNoWatzlet) {
    GlobalConfig config = CreateSampleConfig();
    // Remove watzlets from the first shard
    config.mutable_clusters(0)->mutable_shards(0)->clear_watzlet();
    EXPECT_FALSE(ConfigUtils::ValidateConfig(config).ok());
}

/**
 * @brief Verifies extraction and formatting of Watzmann endpoints.
 */
TEST_F(ConfigUtilsTest, GetWatzmannEndpoints) {
    GlobalConfig config = CreateSampleConfig();
    auto endpoints = ConfigUtils::GetWatzmannEndpoints(config.clusters(0));
    ASSERT_EQ(endpoints.size(), 1);
    EXPECT_EQ(endpoints[0], "host1:50001");
}

/**
 * @brief Verifies retrieval of a cluster config by index with success and failure paths.
 */
TEST_F(ConfigUtilsTest, GetClusterConfig) {
    GlobalConfig config = CreateSampleConfig();
    auto status = ConfigUtils::GetClusterConfig(config, 0);
    EXPECT_TRUE(status.ok());
    
    status = ConfigUtils::GetClusterConfig(config, 1);
    EXPECT_FALSE(status.ok());
}

/**
 * @brief Verifies retrieval of a Watzmann task configuration by index.
 */
TEST_F(ConfigUtilsTest, GetWatzmannConfig) {
    GlobalConfig config = CreateSampleConfig();
    auto status = ConfigUtils::GetWatzmannConfig(config.clusters(0), 0);
    EXPECT_TRUE(status.ok());
    
    status = ConfigUtils::GetWatzmannConfig(config.clusters(0), 1);
    EXPECT_FALSE(status.ok());
}

/**
 * @brief Verifies retrieval of a Watzlet configuration by index.
 */
TEST_F(ConfigUtilsTest, GetWatzletConfig) {
    GlobalConfig config = CreateSampleConfig();
    auto status = ConfigUtils::GetWatzletConfig(config.clusters(0), 0);
    EXPECT_TRUE(status.ok());
    
    status = ConfigUtils::GetWatzletConfig(config.clusters(0), 1);
    EXPECT_FALSE(status.ok());
}

/**
 * @brief Verifies retrieval of a Watzup configuration by index.
 */
TEST_F(ConfigUtilsTest, GetWatzupConfig) {
    GlobalConfig config = CreateSampleConfig();
    auto status = ConfigUtils::GetWatzupConfig(config.clusters(0), 0);
    EXPECT_TRUE(status.ok());
    
    status = ConfigUtils::GetWatzupConfig(config.clusters(0), 1);
    EXPECT_FALSE(status.ok());
}

/**
 * @brief Verifies helper functions that compute node IDs for Watzmann/Watzlet.
 */
TEST_F(ConfigUtilsTest, GetNodeIds) {
    GlobalConfig config = CreateSampleConfig();
    EXPECT_EQ(ConfigUtils::GetWatzmannNodeId(config.clusters(0), 0), 0);
    EXPECT_EQ(ConfigUtils::GetWatzmannNodeId(config.clusters(0), -1), -1);
    
    EXPECT_EQ(ConfigUtils::GetWatzletNodeId(config, 0), 0);
    EXPECT_EQ(ConfigUtils::GetWatzletNodeId(config, 1), -1);
}

/**
 * @brief Verifies helper functions for building public addresses for gRPC, Web, and Prometheus.
 */
TEST_F(ConfigUtilsTest, GetPublicAddresses) {
    EXPECT_EQ(ConfigUtils::GetPublicGrpcAddress("host", 1234), "host:1234");
    EXPECT_EQ(ConfigUtils::GetPublicWebAddress("host", 1234), "host:1234");
    EXPECT_EQ(ConfigUtils::GetPublicPromAddress("host", 1234), "host:1234");
}

} // namespace watzdb
