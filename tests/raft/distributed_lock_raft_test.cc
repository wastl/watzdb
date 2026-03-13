#include <gtest/gtest.h>
#include "services/common/raft/distributed_lock.h"
#include "services/watzup/watzup_raft_node.h"
#include "services/common/raft/raft_config.h"
#include <prometheus/registry.h>
#include <thread>
#include <chrono>
#include <vector>
#include <atomic>
#include <mutex>

namespace watzdb {

// ---------------------------------------------------------------------------
// Unit tests for DistributedLockState (no Raft, tests the state machine logic)
// ---------------------------------------------------------------------------

TEST(DistributedLockStateTest, AcquireAndRelease) {
    raft::DistributedLockState state;

    // Initially unlocked
    EXPECT_FALSE(state.IsLocked("res1"));
    EXPECT_EQ(state.GetOwner("res1"), "");

    // Acquire
    bool granted = state.ApplyAcquire("res1", "owner-A");
    EXPECT_TRUE(granted);
    EXPECT_TRUE(state.IsLocked("res1"));
    EXPECT_EQ(state.GetOwner("res1"), "owner-A");

    // Second acquire by different owner is denied
    bool granted2 = state.ApplyAcquire("res1", "owner-B");
    EXPECT_FALSE(granted2);
    EXPECT_EQ(state.GetOwner("res1"), "owner-A");  // still held by A

    // Release by correct owner
    state.ApplyRelease("res1", "owner-A");
    EXPECT_FALSE(state.IsLocked("res1"));
    EXPECT_EQ(state.GetOwner("res1"), "");
}

TEST(DistributedLockStateTest, ReleaseByWrongOwnerIsNoop) {
    raft::DistributedLockState state;
    state.ApplyAcquire("res1", "owner-A");
    EXPECT_TRUE(state.IsLocked("res1"));

    // Wrong owner cannot release
    state.ApplyRelease("res1", "owner-B");
    EXPECT_TRUE(state.IsLocked("res1"));
    EXPECT_EQ(state.GetOwner("res1"), "owner-A");

    // Correct owner can release
    state.ApplyRelease("res1", "owner-A");
    EXPECT_FALSE(state.IsLocked("res1"));
}

TEST(DistributedLockStateTest, WaitForLockGranted) {
    raft::DistributedLockState state;

    // Grant the lock in a background thread after a short delay
    std::thread t([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        state.ApplyAcquire("res1", "owner-A");
    });

    bool acquired = state.WaitForLock("res1", "owner-A",
                                       std::chrono::milliseconds(500));
    EXPECT_TRUE(acquired);
    t.join();
}

TEST(DistributedLockStateTest, WaitForLockTimeout) {
    raft::DistributedLockState state;
    // Nobody grants the lock — should time out
    bool acquired = state.WaitForLock("res1", "owner-A",
                                       std::chrono::milliseconds(100));
    EXPECT_FALSE(acquired);
}

TEST(DistributedLockStateTest, WaitNotifiedOnRelease) {
    raft::DistributedLockState state;

    // owner-A holds the lock
    state.ApplyAcquire("res1", "owner-A");

    // owner-B waits; release A then grant B in background
    std::thread t([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        state.ApplyRelease("res1", "owner-A");
        state.ApplyAcquire("res1", "owner-B");
    });

    bool acquired = state.WaitForLock("res1", "owner-B",
                                       std::chrono::milliseconds(500));
    EXPECT_TRUE(acquired);
    t.join();
}

TEST(DistributedLockStateTest, IndependentResources) {
    raft::DistributedLockState state;

    state.ApplyAcquire("res1", "owner-A");
    bool granted = state.ApplyAcquire("res2", "owner-B");
    EXPECT_TRUE(granted);  // different resource — should succeed

    EXPECT_EQ(state.GetOwner("res1"), "owner-A");
    EXPECT_EQ(state.GetOwner("res2"), "owner-B");
}

// ---------------------------------------------------------------------------
// Integration tests for WatzupRaftNode distributed locking (single-node Raft)
// ---------------------------------------------------------------------------

class DistributedLockRaftTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto reg = std::make_shared<prometheus::Registry>();
        auto sm = std::make_shared<WatzupStateMachine>(reg);

        raft::RaftConfig config;
        config.node_id = 1;
        config.endpoint = "127.0.0.1:19700";
        config.log_name = "dist_lock_test";
        config.registry = reg;
        config.enable_listener = false;

        node_ = std::make_unique<WatzupRaftNode>(config, sm);
        ASSERT_TRUE(node_->Initialize().ok());

        // Wait for single-node cluster to elect itself leader
        for (int i = 0; i < 50; ++i) {
            if (node_->isLeader()) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(node_->isLeader()) << "Node did not become leader in time";
    }

    void TearDown() override {
        if (node_) node_->Shutdown();
    }

    std::unique_ptr<WatzupRaftNode> node_;
};

TEST_F(DistributedLockRaftTest, BasicLockAndUnlock) {
    EXPECT_FALSE(node_->IsLocked("resource1"));

    auto guard = node_->Lock("resource1");
    ASSERT_TRUE(guard.has_value()) << "Failed to acquire lock";
    EXPECT_TRUE(node_->IsLocked("resource1"));

    guard->Release();
    // After release, resource should be unlocked
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(node_->IsLocked("resource1"));
}

TEST_F(DistributedLockRaftTest, LockGuardReleasesOnDestruction) {
    {
        auto guard = node_->Lock("resource2");
        ASSERT_TRUE(guard.has_value());
        EXPECT_TRUE(node_->IsLocked("resource2"));
    }  // guard destroyed here — should release
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(node_->IsLocked("resource2"));
}

TEST_F(DistributedLockRaftTest, IndependentResourcesCanBeLocked) {
    auto g1 = node_->Lock("resource-A");
    auto g2 = node_->Lock("resource-B");
    ASSERT_TRUE(g1.has_value());
    ASSERT_TRUE(g2.has_value());
    EXPECT_TRUE(node_->IsLocked("resource-A"));
    EXPECT_TRUE(node_->IsLocked("resource-B"));
}

TEST_F(DistributedLockRaftTest, ConcurrentLocksOnSameResourceAreSerialised) {
    // 10 threads each acquire the same lock, increment a counter, release.
    // If locking works correctly, the counter should equal 10 with no races.
    const int kThreads = 10;
    std::atomic<int> counter{0};
    std::vector<std::thread> threads;

    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&] {
            auto guard = node_->Lock("shared-counter", std::chrono::milliseconds(15000));
            ASSERT_TRUE(guard.has_value()) << "Failed to acquire lock";
            // Critical section: read-modify-write
            int val = counter.load();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            counter.store(val + 1);
            // guard destructor releases
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(counter.load(), kThreads);
}

TEST_F(DistributedLockRaftTest, LockTimeoutReturnsNullopt) {
    // Acquire the lock and hold it; a second attempt with short timeout should fail.
    auto guard = node_->Lock("timeout-resource");
    ASSERT_TRUE(guard.has_value());

    // Try to acquire again with a very short timeout — should time out
    // (single-node Raft: the LOCK_ACQUIRE will be committed but not granted
    //  since the resource is already held)
    auto guard2 = node_->Lock("timeout-resource", std::chrono::milliseconds(300));
    EXPECT_FALSE(guard2.has_value());
}

} // namespace watzdb
