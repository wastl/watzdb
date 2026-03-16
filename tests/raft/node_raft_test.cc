#include <gtest/gtest.h>
#include "services/common/raft/raft_node.h"
#include "raft.pb.h"
#include <prometheus/registry.h>
#include <thread>
#include <chrono>

namespace watzdb::raft {

class MockRaftNode : public RaftNode {
public:
    MockRaftNode(const RaftConfig& config) : RaftNode(config) {}
    
    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override {
        applied_entries.push_back(entry);
        return absl::OkStatus();
    }
    
    std::vector<RaftAppLogEntry> applied_entries;
};

/**
 * @brief Tests basic initialization and identification of a RaftNode.
 *
 * Verifies that the node initializes successfully, reports the correct 
 * ID, and starts in a non-leader role.
 */
TEST(RaftNodeTest, Initialization) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12346";
    config.log_name = "test_node";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;
    
    MockRaftNode node(config);
    EXPECT_TRUE(node.Initialize().ok());
    EXPECT_FALSE(node.IsLeader()); // Not leader initially
    EXPECT_EQ(node.GetId(), 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Verifies the GetId method of the RaftNode.
 */
TEST(RaftNodeTest, GetId) {
    RaftConfig config;
    config.node_id = 42;
    config.endpoint = "127.0.0.1:12354";
    config.log_name = "test_node_id";
    config.registry = std::make_shared<prometheus::Registry>();

    MockRaftNode node(config);
    EXPECT_EQ(node.GetId(), 42);
}

/**
 * @brief Tests that LeaveCluster fails when called on a node that is not the leader.
 */
TEST(RaftNodeTest, LeaveClusterNotLeader) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12355";
    config.log_name = "test_node_leave";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;

    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());

    // Cannot leave cluster if not leader
    auto status = node.LeaveCluster(2);
    EXPECT_FALSE(status.ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Sanity check for leadership control methods.
 *
 * Verifies that RequestLeadership and YieldLeadership can be called without crashing.
 */
TEST(RaftNodeTest, LeadershipMethods) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12356";
    config.log_name = "test_node_leadership";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;

    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());

    // These should not crash
    auto req_status = node.RequestLeadership();
    // In unit test with listener disabled, leadership request may not be accepted. Just ensure no crash.
    (void)req_status;
    EXPECT_TRUE(node.YieldLeadership().ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Verifies that status and participant updates don't crash and report 
 * initial follower state.
 */
TEST(RaftNodeTest, UpdateStatusAndParticipants) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12357";
    config.log_name = "test_node_update";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;

    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());

    // Should not crash
    node.UpdateStatus();
    node.UpdateParticipants();
    
    RaftStatus status = node.GetStatus();
    EXPECT_EQ(status.role, "FOLLOWER");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Tests that a role change callback can be registered.
 */
TEST(RaftNodeTest, RoleChangeCallback) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12358";
    config.log_name = "test_node_cb";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;

    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());

    bool callback_called = false;
    node.SetRoleChangeCallback([&callback_called](nuraft::srv_role role) {
        callback_called = true;
    });
    // Callback is stored, but not easily triggered in unit test without more mocking
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Verifies that SendEntry fails when the node is not the leader.
 */
TEST(RaftNodeTest, SendEntryNotLeader) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12347";
    config.log_name = "test_node_not_leader";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;
    
    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());
    
    RaftAppLogEntry entry;
    entry.set_type(RaftAppLogEntry::PUT);
    entry.mutable_put()->set_key("key");
    entry.mutable_put()->mutable_value()->set_content("value");
    
    // Initially not leader, so SendEntry should fail
    auto status = node.SendEntry(entry);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Verifies that GetStatus returns the expected initial FOLLOWER role.
 */
TEST(RaftNodeTest, GetStatus) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12348";
    config.log_name = "test_node_status";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;
    
    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());
    
    RaftStatus status = node.GetStatus();
    // Default status from RaftStatusManager
    EXPECT_EQ(status.role, "FOLLOWER");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

/**
 * @brief Verifies that JoinCluster fails when called on a node that is not the leader.
 */
TEST(RaftNodeTest, JoinClusterNotLeader) {
    RaftConfig config;
    config.node_id = 1;
    config.endpoint = "127.0.0.1:12349";
    config.log_name = "test_node_join";
    config.registry = std::make_shared<prometheus::Registry>();
    config.enable_listener = false;
    
    MockRaftNode node(config);
    ASSERT_TRUE(node.Initialize().ok());
    
    // Cannot join cluster if not leader (at least in this implementation)
    auto status = node.JoinCluster(2, "127.0.0.1:12350");
    EXPECT_FALSE(status.ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(node.Shutdown().ok());
}

} // namespace watzdb::raft
