#include <gtest/gtest.h>
#include "services/common/raft/raft_node.h"
#include "raft.pb.h"
#include <chrono>
#include <thread>
#include <vector>
#include <memory>
#include <filesystem>
#include <atomic>

namespace watzdb::raft {

class TestRaftNode : public RaftNode {
public:
    TestRaftNode(const RaftConfig& config) : RaftNode(config) {}

    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override {
        std::lock_guard<std::mutex> lock(mu_);
        applied_entries_.push_back(entry);
        return absl::OkStatus();
    }

    std::vector<RaftAppLogEntry> GetAppliedEntries() {
        std::lock_guard<std::mutex> lock(mu_);
        return applied_entries_;
    }

private:
    std::mutex mu_;
    std::vector<RaftAppLogEntry> applied_entries_;
};

class RaftCornerCaseTest : public ::testing::Test {
protected:
    void SetUp() override {
        std::filesystem::remove_all("raft_corner_test_data");
        std::filesystem::create_directory("raft_corner_test_data");
    }

    void TearDown() override {
        for (auto& node : nodes_) if (node) node->Shutdown();
        nodes_.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        std::filesystem::remove_all("raft_corner_test_data");
    }

    std::vector<std::unique_ptr<TestRaftNode>> nodes_;

    void CreateCluster(int num_nodes, int base_port = 13000, bool auto_forwarding = true) {
        // Node 1
        RaftConfig cfg1;
        cfg1.node_id = 1;
        cfg1.endpoint = "127.0.0.1:" + std::to_string(base_port + 1);
        cfg1.registry = std::make_shared<prometheus::Registry>();
        cfg1.log_name = "Node1";
        cfg1.auto_forwarding = auto_forwarding;
        auto node1 = std::make_unique<TestRaftNode>(cfg1);
        ASSERT_TRUE(node1->Initialize().ok());
        nodes_.push_back(std::move(node1));

        bool n1_leader = false;
        for (int i = 0; i < 50; ++i) {
            if (nodes_[0]->isLeader()) { n1_leader = true; break; }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(n1_leader);

        for (int i = 2; i <= num_nodes; ++i) {
            RaftConfig cfg;
            cfg.node_id = i;
            cfg.endpoint = "127.0.0.1:" + std::to_string(base_port + i);
            cfg.seed_endpoint = "127.0.0.1:" + std::to_string(base_port + 1);
            cfg.registry = std::make_shared<prometheus::Registry>();
            cfg.log_name = "Node" + std::to_string(i);
            cfg.auto_forwarding = auto_forwarding;
            auto node = std::make_unique<TestRaftNode>(cfg);
            ASSERT_TRUE(node->Initialize().ok());
            ASSERT_TRUE(nodes_[0]->JoinCluster(i, cfg.endpoint).ok());
            nodes_.push_back(std::move(node));
        }
        
        // Wait for sync
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
};

    /**
     * @brief Verifies that a node cannot join a cluster by pointing its seed endpoint to a non-leader.
     */
    TEST_F(RaftCornerCaseTest, JoinNonLeaderFails) {
    CreateCluster(2, 13000, false); // Disable auto-forwarding
    // Node 2 is follower. Try to join Node 3 via Node 2.
    RaftConfig cfg3;
    cfg3.node_id = 3;
    cfg3.endpoint = "127.0.0.1:13003";
    cfg3.seed_endpoint = "127.0.0.1:13002"; // Point to Node 2
    cfg3.registry = std::make_shared<prometheus::Registry>();
    cfg3.auto_forwarding = false; // Disable auto-forwarding for Node 3 as well
    auto node3 = std::make_unique<TestRaftNode>(cfg3);
    ASSERT_TRUE(node3->Initialize().ok());

    auto status = nodes_[1]->JoinCluster(3, cfg3.endpoint);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition);
    EXPECT_TRUE(status.message().find("Not the leader") != std::string::npos || status.message().find("not leader") != std::string::npos);
}

    /**
     * @brief Verifies that sending an entry to a follower fails when auto-forwarding is disabled.
     */
    TEST_F(RaftCornerCaseTest, SendEntryToFollowerFails) {
    CreateCluster(2);
    RaftAppLogEntry entry;
    entry.set_type(RaftAppLogEntry::PUT);
    entry.mutable_put()->set_key("key");
    entry.mutable_put()->mutable_value()->set_content("val");

    // nodes_[1] is follower.
    // NOTE: By default auto_forwarding is ON in our RaftNode, so SendEntry to follower
    // will succeed (it is forwarded to leader). We need to check the config to ensure
    // we test the non-forwarding case if we want an error.
    
    // Disable auto-forwarding on Node 2 to test the failure
    // We'd need to recreate the cluster with auto_forwarding = false
    nodes_.clear();
    CreateCluster(2, 14000, false); 

    // nodes_[1] is follower again, now with auto_forwarding = false
    auto status = nodes_[1]->SendEntry(entry);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition);
}

} // namespace watzdb::raft
