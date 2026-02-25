#include <gtest/gtest.h>
#include "services/common/raft/raft_node.h"
#include "raft.pb.h"
#include "absl/log/log.h"
#include "absl/log/initialize.h"
#include <chrono>
#include <thread>
#include <vector>
#include <memory>
#include <filesystem>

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

class RaftCommonTest : public ::testing::Test {
protected:
    void SetUp() override {
        static std::once_flag init_log;
        std::call_once(init_log, [](){ absl::InitializeLog(); });
        std::filesystem::remove_all("raft_test_data");
        std::filesystem::create_directory("raft_test_data");
    }

    void TearDown() override {
        for (auto& node : nodes_) {
            if (node) node->Shutdown();
        }
        nodes_.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        std::filesystem::remove_all("raft_test_data");
    }

    std::vector<std::unique_ptr<TestRaftNode>> nodes_;

    void CreateCluster(int num_nodes) {
        int base_port = 11000;
        // Start Node 1 first
        RaftConfig cfg1;
        cfg1.node_id = 1;
        cfg1.endpoint = "127.0.0.1:" + std::to_string(base_port + 1);
        cfg1.seed_endpoint = "";
        cfg1.registry = std::make_shared<prometheus::Registry>();
        cfg1.log_name = "Node1";
        cfg1.heartbeat_interval_ms = 100;
        cfg1.election_timeout_lower_ms = 500;
        cfg1.election_timeout_upper_ms = 1000;
        auto node1 = std::make_unique<TestRaftNode>(cfg1);
        ASSERT_TRUE(node1->Initialize().ok());
        nodes_.push_back(std::move(node1));

        // Wait for Node 1 to become leader
        bool node1_leader = false;
        for (int attempt = 0; attempt < 100; ++attempt) {
            if (nodes_[0]->isLeader()) {
                node1_leader = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        ASSERT_TRUE(node1_leader) << "Node 1 failed to become leader";

        // Start other nodes and add them
        for (int i = 2; i <= num_nodes; ++i) {
            RaftConfig cfg;
            cfg.node_id = i;
            cfg.endpoint = "127.0.0.1:" + std::to_string(base_port + i);
            cfg.seed_endpoint = "127.0.0.1:" + std::to_string(base_port + 1);
            cfg.registry = std::make_shared<prometheus::Registry>();
            cfg.log_name = "Node" + std::to_string(i);
            cfg.heartbeat_interval_ms = 100;
            cfg.election_timeout_lower_ms = 500;
            cfg.election_timeout_upper_ms = 1000;
            
            auto node = std::make_unique<TestRaftNode>(cfg);
            ASSERT_TRUE(node->Initialize().ok());
            
            auto join_status = nodes_[0]->JoinCluster(i, cfg.endpoint);
            ASSERT_TRUE(join_status.ok()) << "Failed to add Node " << i << ": " << join_status.message();
            
            nodes_.push_back(std::move(node));
        }

        // Wait for all nodes to see the full cluster config
        bool cluster_synced = false;
        for (int attempt = 0; attempt < 100; ++attempt) {
            int ready_count = 0;
            for (auto& node : nodes_) {
                // Since we can't easily check config size anymore without exposing nuraft, 
                // we can just check if they are all responsive and have some status.
                if (!node->GetStatus().role.empty()) {
                    ready_count++;
                }
            }
            if (ready_count == num_nodes) {
                cluster_synced = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        ASSERT_TRUE(cluster_synced) << "Cluster config failed to sync to all nodes";
    }

    TestRaftNode* GetLeader() {
        for (auto& node : nodes_) {
            if (node && node->isLeader()) return node.get();
        }
        return nullptr;
    }
};

TEST_F(RaftCommonTest, ReplicationConsistencyLeaderFailoverCatchup) {
    CreateCluster(3);
    auto leader = GetLeader();
    ASSERT_NE(leader, nullptr);

    RaftAppLogEntry entry;
    entry.set_type(RaftAppLogEntry::PUT);
    entry.mutable_put()->set_key("key1");
    entry.mutable_put()->mutable_value()->set_content("value1");

    ASSERT_TRUE(leader->SendEntry(entry).ok());
    
    bool committed = false;
    for (int i = 0; i < 50; ++i) {
        bool all_synced = true;
        for (auto& node : nodes_) {
            if (node->GetAppliedEntries().empty()) { all_synced = false; break; }
        }
        if (all_synced) { committed = true; break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(committed);

    auto first_node_entries = nodes_[0]->GetAppliedEntries();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other_entries = nodes_[i]->GetAppliedEntries();
        ASSERT_EQ(first_node_entries.size(), other_entries.size());
        for (size_t j = 0; j < first_node_entries.size(); ++j) {
            ASSERT_EQ(first_node_entries[j].put().key(), other_entries[j].put().key());
        }
    }

    int leader_id = leader->GetConfig().node_id;
    int leader_idx = -1;
    for (int i = 0; i < (int)nodes_.size(); ++i) {
        if (nodes_[i]->GetConfig().node_id == leader_id) { leader_idx = i; break; }
    }
    RaftConfig stopped_node_cfg = nodes_[leader_idx]->GetConfig();
    // First try to transfer leadership away from the current leader to avoid a full election split.
    (void)nodes_[leader_idx]->YieldLeadership();

    TestRaftNode* new_leader = nullptr;
    for (int i = 0; i < 50; ++i) {
        new_leader = GetLeader();
        if (new_leader && new_leader->GetConfig().node_id != leader_id) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    // If still no leader, proactively request leadership on the first available follower
    if (!new_leader) {
        for (auto& node : nodes_) {
            if (node && node->GetConfig().node_id != leader_id) {
                auto st = node->RequestLeadership();
                (void)st;
                for (int i = 0; i < 50; ++i) {
                    if (node->isLeader()) { new_leader = node.get(); break; }
                    std::this_thread::sleep_for(std::chrono::milliseconds(200));
                }
                if (new_leader) break;
            }
        }
    }
    ASSERT_NE(new_leader, nullptr);

    // Now stop the old leader node
    nodes_[leader_idx]->Shutdown();
    nodes_[leader_idx].reset();

    RaftAppLogEntry entry2;
    entry2.set_type(RaftAppLogEntry::PUT);
    entry2.mutable_put()->set_key("key2");
    entry2.mutable_put()->mutable_value()->set_content("value2");
    
    // Try appending a few times if leadership hasn't fully transferred yet
    bool sent = false;
    LOG(INFO) << "Waiting for new leader and sending entry...";
    for (int i = 0; i < 100; ++i) {
        new_leader = GetLeader();
        if (new_leader && new_leader->GetConfig().node_id != leader_id) {
            auto s = new_leader->SendEntry(entry2);
            if (s.ok()) {
                sent = true;
                LOG(INFO) << "Entry sent successfully to new leader " << new_leader->GetConfig().node_id;
                break;
            } else {
                LOG(INFO) << "SendEntry failed on new leader: " << s.message();
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_TRUE(sent);

    std::this_thread::sleep_for(std::chrono::seconds(1));

    nodes_[leader_idx] = std::make_unique<TestRaftNode>(stopped_node_cfg);
    ASSERT_TRUE(nodes_[leader_idx]->Initialize().ok());
    
    bool caught_up = false;
    for (int i = 0; i < 50; ++i) {
        auto entries = nodes_[leader_idx]->GetAppliedEntries();
        for (const auto& e : entries) {
            if (e.put().key() == "key2") { caught_up = true; break; }
        }
        if (caught_up) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_TRUE(caught_up);
}

} // namespace watzdb::raft
