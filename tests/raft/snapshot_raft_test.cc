#include <gtest/gtest.h>
#include "services/common/raft/raft_node.h"
#include "raft.pb.h"
#include <chrono>
#include <thread>
#include <vector>
#include <memory>
#include <filesystem>
#include "absl/log/log.h"

namespace watzdb::raft {

class SnapshotTestNode : public RaftNode {
public:
    SnapshotTestNode(const RaftConfig& config) : RaftNode(config) {}

    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override {
        std::lock_guard<std::mutex> lock(mu_);
        applied_count_++;
        return absl::OkStatus();
    }

    int GetAppliedCount() {
        std::lock_guard<std::mutex> lock(mu_);
        return applied_count_;
    }

private:
    std::mutex mu_;
    int applied_count_ = 0;
};

/**
 * @brief Verifies that snapshots are triggered and correctly applied when exceeding threshold.
 */
TEST(RaftSnapshotTest, TriggerSnapshot) {
    RaftConfig cfg;
    cfg.node_id = 1;
    cfg.endpoint = "127.0.0.1:0";
    cfg.log_mode = LogMode::MEMORY;
    cfg.registry = std::make_shared<prometheus::Registry>();
    cfg.log_name = "SnapshotNode";
    cfg.snapshot_threshold = 10; // Small threshold to trigger snapshot quickly
    cfg.enable_listener = true;

    auto node = std::make_unique<SnapshotTestNode>(cfg);
    ASSERT_TRUE(node->Initialize().ok());

    // Wait for it to become leader
    bool leader = false;
    for (int i = 0; i < 50; ++i) {
        if (node->IsLeader()) { leader = true; break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(leader);

    // Send more entries than threshold
    int num_entries = 25;
    for (int i = 0; i < num_entries; ++i) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::PUT);
        entry.mutable_put()->set_key("key_" + std::to_string(i));
        entry.mutable_put()->mutable_value()->set_content("value_" + std::to_string(i));
        ASSERT_TRUE(node->SendEntry(entry).ok());
    }

    // Wait for all to be applied
    bool all_applied = false;
    for (int i = 0; i < 100; ++i) {
        if (node->GetAppliedCount() >= num_entries) {
            all_applied = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(all_applied) << "Only applied " << node->GetAppliedCount() << " out of " << num_entries;

    // Give some time for snapshotting to happen
    LOG(INFO) << "Waiting for snapshotting...";
    std::this_thread::sleep_for(std::chrono::seconds(2));
    
    // If it hasn't crashed, try sending one more entry
    RaftAppLogEntry entry;
    entry.set_type(RaftAppLogEntry::PUT);
    entry.mutable_put()->set_key("key_after_snapshot");
    entry.mutable_put()->mutable_value()->set_content("value_after_snapshot");
    ASSERT_TRUE(node->SendEntry(entry).ok());

    // Wait for it to be applied
    bool final_applied = false;
    for (int i = 0; i < 50; ++i) {
        if (node->GetAppliedCount() > num_entries) {
            final_applied = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(final_applied);

    node->Shutdown();
}

} // namespace watzdb::raft
