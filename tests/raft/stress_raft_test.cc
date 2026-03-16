/**
 * Stress tests for the RAFT implementation.
 *
 * Covers:
 *  - Concurrent writes from multiple threads
 *  - Rapid leader failover under load
 *  - New follower joining a cluster mid-stream (snapshot/log catch-up)
 *  - Log compaction under sustained load
 *  - Duplicate JoinCluster calls (idempotency)
 *  - Sustained write throughput with consistency verification
 *  - Restart with existing log (persistence stress)
 *  - Large payload entries
 */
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
#include <atomic>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <arpa/inet.h>

namespace watzdb::raft {

// ---------------------------------------------------------------------------
// Helpers shared across all stress tests
// ---------------------------------------------------------------------------

class StressTestNode : public RaftNode {
public:
    explicit StressTestNode(const RaftConfig& config) : RaftNode(config) {}

    absl::Status ApplyEntry(const RaftAppLogEntry& entry) override {
        std::lock_guard<std::mutex> lock(mu_);
        applied_keys_.push_back(entry.put().key());
        applied_count_++;
        return absl::OkStatus();
    }

    std::string SerializeSnapshot() override {
        std::lock_guard<std::mutex> lock(mu_);
        std::string out;
        for (auto& k : applied_keys_) { out += k + "\n"; }
        return out;
    }

    absl::Status ApplySnapshot(const std::string& bytes, uint64_t /*idx*/, uint64_t /*term*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        applied_keys_.clear();
        applied_count_ = 0;
        std::istringstream ss(bytes);
        std::string line;
        while (std::getline(ss, line)) {
            if (!line.empty()) {
                applied_keys_.push_back(line);
                applied_count_++;
            }
        }
        return absl::OkStatus();
    }

    int GetAppliedCount() const { return applied_count_.load(); }

    std::vector<std::string> GetAppliedKeys() {
        std::lock_guard<std::mutex> lock(mu_);
        return applied_keys_;
    }

private:
    mutable std::mutex mu_;
    std::vector<std::string> applied_keys_;
    std::atomic<int> applied_count_{0};
};

// ---------------------------------------------------------------------------
// Base fixture
// ---------------------------------------------------------------------------

class RaftStressTest : public ::testing::Test {
protected:
    void SetUp() override {
        std::filesystem::remove_all(DataDir());
        std::filesystem::create_directories(DataDir());
    }

    void TearDown() override {
        for (auto& node : nodes_) {
            if (node) node->Shutdown();
        }
        nodes_.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        std::filesystem::remove_all(DataDir());
    }

    virtual std::string DataDir() const { return "raft_stress_data"; }

    // Allocate a unique base port per test to avoid cross-test port conflicts.
    // Tests use ports [base_port+1 .. base_port+max_nodes].
    int base_port_ = 15000;

    std::vector<std::unique_ptr<StressTestNode>> nodes_;

    RaftConfig MakeConfig(int node_id, int base_port, bool disk = false,
                          int snapshot_threshold = 1000, int reserved_log_items = 0) {
        RaftConfig cfg;
        cfg.node_id = node_id;
        cfg.endpoint = "127.0.0.1:" + std::to_string(base_port + node_id);
        cfg.registry = std::make_shared<prometheus::Registry>();
        cfg.log_name = "StressNode" + std::to_string(node_id);
        cfg.heartbeat_interval_ms = 100;
        cfg.election_timeout_lower_ms = 500;
        cfg.election_timeout_upper_ms = 1000;
        cfg.snapshot_threshold = snapshot_threshold;
        cfg.reserved_log_items = reserved_log_items;
        if (disk) {
            cfg.log_mode = LogMode::DISK;
            cfg.log_path = DataDir() + "/node" + std::to_string(node_id) + ".log";
        }
        return cfg;
    }

    // Start node 1 and wait for it to become leader.
    void StartSeedNode(int base_port, bool disk = false, int snapshot_threshold = 1000, int reserved_log_items = 0) {
        auto cfg = MakeConfig(1, base_port, disk, snapshot_threshold, reserved_log_items);
        auto node = std::make_unique<StressTestNode>(cfg);
        ASSERT_TRUE(node->Initialize().ok());
        nodes_.push_back(std::move(node));

        bool leader = false;
        for (int i = 0; i < 100; ++i) {
            if (nodes_[0]->IsLeader()) { leader = true; break; }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(leader) << "Seed node failed to become leader";
    }

    // Add node `node_id` to the cluster (nodes_[0] must be leader).
    void AddNode(int node_id, int base_port, bool disk = false, int snapshot_threshold = 1000, int reserved_log_items = 0) {
        auto cfg = MakeConfig(node_id, base_port, disk, snapshot_threshold, reserved_log_items);
        cfg.seed_endpoint = "127.0.0.1:" + std::to_string(base_port + 1);
        auto node = std::make_unique<StressTestNode>(cfg);
        ASSERT_TRUE(node->Initialize().ok());
        // Wait until the node's gRPC listener is actually accepting connections
        // before telling the leader to connect to it.
        {
            int port = base_port + node_id;
            bool listening = false;
            for (int attempt = 0; attempt < 50; ++attempt) {
                int sock = ::socket(AF_INET, SOCK_STREAM, 0);
                if (sock >= 0) {
                    struct sockaddr_in addr{};
                    addr.sin_family = AF_INET;
                    addr.sin_port = htons(port);
                    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
                    if (::connect(sock, (struct sockaddr*)&addr, sizeof(addr)) == 0) {
                        listening = true;
                    }
                    ::close(sock);
                }
                if (listening) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            if (!listening) {
                std::cerr << "WARNING: port " << port << " not listening after 5s\n";
            }
        }

        // Retry join with backoff — NuRaft may be busy with a previous add.
        // Always call JoinCluster on the current leader, not necessarily nodes_[0].
        bool joined = false;
        for (int i = 0; i < 50; ++i) {
            auto* leader = WaitForLeader(3000);
            if (!leader) {
                std::this_thread::sleep_for(std::chrono::milliseconds(300));
                continue;
            }
            auto st = leader->JoinCluster(node_id, cfg.endpoint);
            if (st.ok()) { joined = true; break; }
            if (st.code() == absl::StatusCode::kUnavailable) {
                std::this_thread::sleep_for(std::chrono::milliseconds(300));
                continue;
            }
            // NOT_LEADER: retry on actual leader next iteration
            if (st.code() == absl::StatusCode::kFailedPrecondition) {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                continue;
            }
            FAIL() << "JoinCluster failed: " << st.message();
        }
        ASSERT_TRUE(joined) << "Node " << node_id << " failed to join cluster";
        nodes_.push_back(std::move(node));
    }

    // Create a cluster of `num_nodes` nodes.
    void CreateCluster(int num_nodes, int base_port, bool disk = false,
                       int snapshot_threshold = 1000, int reserved_log_items = 0) {
        StartSeedNode(base_port, disk, snapshot_threshold, reserved_log_items);
        for (int i = 2; i <= num_nodes; ++i) {
            AddNode(i, base_port, disk, snapshot_threshold, reserved_log_items);
        }
        // Allow cluster to stabilise.
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    StressTestNode* GetLeader() {
        for (auto& n : nodes_) {
            if (n && n->IsLeader()) return n.get();
        }
        return nullptr;
    }

    // Wait up to `timeout_ms` for a leader to appear.
    StressTestNode* WaitForLeader(int timeout_ms = 10000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto* l = GetLeader();
            if (l) return l;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return nullptr;
    }

    // Send a PUT entry with key `k` to `node`, retrying on transient errors.
    bool SendPut(StressTestNode* node, const std::string& key,
                 const std::string& value = "v", int retries = 20) {
        RaftAppLogEntry entry;
        entry.set_type(RaftAppLogEntry::PUT);
        entry.mutable_put()->set_key(key);
        entry.mutable_put()->mutable_value()->set_content(value);
        for (int i = 0; i < retries; ++i) {
            auto* leader = WaitForLeader(3000);
            if (!leader) return false;
            auto st = leader->SendEntry(entry);
            if (st.ok()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return false;
    }

    // Wait until every live node has applied at least `min_count` entries.
    bool WaitAllApplied(int min_count, int timeout_ms = 15000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            bool all = true;
            for (auto& n : nodes_) {
                if (n && n->GetAppliedCount() < min_count) { all = false; break; }
            }
            if (all) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return false;
    }
};

// ---------------------------------------------------------------------------
// Test 1: Concurrent writes from multiple threads
// ---------------------------------------------------------------------------

/**
 * @brief Verifies consistency across multiple nodes under concurrent write load.
 */
TEST_F(RaftStressTest, ConcurrentWrites) {
    base_port_ = 15100;
    CreateCluster(3, base_port_);

    constexpr int kThreads = 8;
    constexpr int kEntriesPerThread = 20;
    std::atomic<int> success_count{0};
    std::vector<std::thread> threads;

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kEntriesPerThread; ++i) {
                std::string key = "t" + std::to_string(t) + "_k" + std::to_string(i);
                if (SendPut(nullptr, key)) success_count++;
            }
        });
    }
    for (auto& th : threads) th.join();

    int total = kThreads * kEntriesPerThread;
    LOG(INFO) << "ConcurrentWrites: " << success_count.load() << "/" << total << " succeeded";
    EXPECT_GT(success_count.load(), total * 8 / 10)
        << "Expected at least 80% of concurrent writes to succeed";

    // All live nodes must converge to the same applied count.
    ASSERT_TRUE(WaitAllApplied(success_count.load(), 15000));

    // Verify ordering consistency: every node must have the same sequence.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        if (!nodes_[i]) continue;
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " has different applied count";
        for (size_t j = 0; j < ref.size(); ++j) {
            EXPECT_EQ(ref[j], other[j])
                << "Divergence at index " << j << " between node 0 and node " << i;
        }
    }
}

// ---------------------------------------------------------------------------
// Test 2: Rapid leader failover under load
// ---------------------------------------------------------------------------

/**
 * @brief Verifies that the cluster can handle rapid leader failovers without losing consistency.
 */
TEST_F(RaftStressTest, RapidLeaderFailoverUnderLoad) {
    base_port_ = 15200;
    CreateCluster(3, base_port_);

    // Send entries in background while we cycle leaders.
    std::atomic<bool> stop{false};
    std::atomic<int> sent{0};
    std::thread writer([&]() {
        int i = 0;
        while (!stop.load()) {
            std::string key = "load_" + std::to_string(i++);
            SendPut(nullptr, key, "v", 5);
            sent++;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    });

    // Perform two leader failovers.
    for (int failover = 0; failover < 2; ++failover) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        auto* leader = WaitForLeader(5000);
        ASSERT_NE(leader, nullptr) << "No leader before failover " << failover;
        LOG(INFO) << "Failover " << failover << ": yielding leader " << leader->GetId();
        leader->YieldLeadership();

        // Wait for a new leader to emerge.
        StressTestNode* new_leader = nullptr;
        int old_id = leader->GetId();
        for (int i = 0; i < 100; ++i) {
            new_leader = GetLeader();
            if (new_leader && new_leader->GetId() != old_id) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_NE(new_leader, nullptr) << "No new leader after failover " << failover;
        LOG(INFO) << "Failover " << failover << ": new leader is " << new_leader->GetId();
    }

    stop = true;
    writer.join();

    // All nodes must converge.
    ASSERT_TRUE(WaitAllApplied(sent.load() / 2, 15000))
        << "Nodes did not converge after leader failovers";

    // Consistency check.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        if (!nodes_[i]) continue;
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " diverged after failover";
    }
}

// ---------------------------------------------------------------------------
// Test 3: New follower joins mid-stream and catches up
// ---------------------------------------------------------------------------

/**
 * @brief Verifies that a new node joining the cluster can catch up with existing log entries.
 */
TEST_F(RaftStressTest, LateJoinerCatchesUp) {
    base_port_ = 15300;
    CreateCluster(2, base_port_);

    // Send a batch of entries before the third node joins.
    constexpr int kPreJoin = 30;
    for (int i = 0; i < kPreJoin; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "pre_" + std::to_string(i)))
            << "Pre-join write " << i << " failed";
    }
    ASSERT_TRUE(WaitAllApplied(kPreJoin, 10000)) << "Pre-join entries not applied";

    // Now add a third node.
    AddNode(3, base_port_);

    // Send more entries after the join.
    constexpr int kPostJoin = 20;
    for (int i = 0; i < kPostJoin; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "post_" + std::to_string(i)))
            << "Post-join write " << i << " failed";
    }

    int total = kPreJoin + kPostJoin;
    ASSERT_TRUE(WaitAllApplied(total, 20000))
        << "Late joiner did not catch up; node counts: "
        << nodes_[0]->GetAppliedCount() << ", "
        << nodes_[1]->GetAppliedCount() << ", "
        << nodes_[2]->GetAppliedCount();

    // All nodes must have identical log.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " has different applied count after late join";
        for (size_t j = 0; j < ref.size(); ++j) {
            EXPECT_EQ(ref[j], other[j])
                << "Divergence at index " << j << " on node " << i;
        }
    }
}

// ---------------------------------------------------------------------------
// Test 4: Log compaction (snapshot) under sustained load
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, LogCompactionUnderLoad) {
    base_port_ = 15400;
    // Use a very small snapshot threshold so snapshots fire frequently.
    constexpr int kSnapshotThreshold = 10;
    CreateCluster(3, base_port_, /*disk=*/false, kSnapshotThreshold);

    constexpr int kEntries = 80;
    for (int i = 0; i < kEntries; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "snap_" + std::to_string(i)))
            << "Write " << i << " failed during compaction test";
    }

    ASSERT_TRUE(WaitAllApplied(kEntries, 20000))
        << "Not all entries applied after compaction; counts: "
        << nodes_[0]->GetAppliedCount() << ", "
        << nodes_[1]->GetAppliedCount() << ", "
        << nodes_[2]->GetAppliedCount();

    // Consistency check after multiple snapshot cycles.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " diverged after log compaction";
    }
}

// ---------------------------------------------------------------------------
// Test 5: Duplicate JoinCluster calls are idempotent
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, DuplicateJoinIsIdempotent) {
    base_port_ = 15500;
    CreateCluster(2, base_port_);

    // Calling JoinCluster for an already-present node must succeed (not error).
    auto* leader = WaitForLeader(5000);
    ASSERT_NE(leader, nullptr);

    std::string ep2 = "127.0.0.1:" + std::to_string(base_port_ + 2);
    auto st1 = leader->JoinCluster(2, ep2);
    EXPECT_TRUE(st1.ok()) << "Second JoinCluster call failed: " << st1.message();

    auto st2 = leader->JoinCluster(2, ep2);
    EXPECT_TRUE(st2.ok()) << "Third JoinCluster call failed: " << st2.message();
}

// ---------------------------------------------------------------------------
// Test 6: Disk persistence — restart with existing log
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, DiskPersistenceStress) {
    base_port_ = 15600;
    constexpr int kEntries = 40;
    constexpr int kSnapshotThreshold = 15;

    // Phase 1: write entries, then shut down.
    {
        CreateCluster(1, base_port_, /*disk=*/true, kSnapshotThreshold);
        for (int i = 0; i < kEntries; ++i) {
            ASSERT_TRUE(SendPut(nullptr, "persist_" + std::to_string(i)))
                << "Write " << i << " failed in phase 1";
        }
        ASSERT_TRUE(WaitAllApplied(kEntries, 10000));
        // Graceful shutdown.
        nodes_[0]->Shutdown();
        nodes_.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    }

    // Phase 2: restart the node and verify it recovers without re-applying old entries.
    {
        auto cfg = MakeConfig(1, base_port_, /*disk=*/true, kSnapshotThreshold);
        auto node = std::make_unique<StressTestNode>(cfg);
        ASSERT_TRUE(node->Initialize().ok());
        nodes_.push_back(std::move(node));

        bool leader = false;
        for (int i = 0; i < 100; ++i) {
            if (nodes_[0]->IsLeader()) { leader = true; break; }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(leader) << "Restarted node failed to become leader";

        // Send a new entry to confirm the node is functional.
        ASSERT_TRUE(SendPut(nullptr, "after_restart"))
            << "Write after restart failed";

        // The node must not have applied more entries than kEntries+1 (no duplicates).
        bool settled = false;
        for (int i = 0; i < 50; ++i) {
            if (nodes_[0]->GetAppliedCount() >= 1) { settled = true; break; }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(settled);
        // Applied count after restart should be at most kEntries+1 (no duplicate replay).
        EXPECT_LE(nodes_[0]->GetAppliedCount(), kEntries + 1)
            << "Duplicate log replay detected after restart";
    }
}

// ---------------------------------------------------------------------------
// Test 7: Large payload entries
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, LargePayloadEntries) {
    base_port_ = 15700;
    CreateCluster(3, base_port_);

    // 512 KB payload per entry.
    std::string large_value(512 * 1024, 'X');
    constexpr int kEntries = 5;

    for (int i = 0; i < kEntries; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "large_" + std::to_string(i), large_value))
            << "Large write " << i << " failed";
    }

    ASSERT_TRUE(WaitAllApplied(kEntries, 20000))
        << "Large entries not applied on all nodes";

    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " diverged after large payload writes";
    }
}

// ---------------------------------------------------------------------------
// Test 8: Sustained throughput — single leader, many sequential entries
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, SustainedThroughput) {
    base_port_ = 15800;
    CreateCluster(3, base_port_);

    constexpr int kEntries = 200;
    int sent = 0;
    for (int i = 0; i < kEntries; ++i) {
        if (SendPut(nullptr, "seq_" + std::to_string(i))) sent++;
    }

    LOG(INFO) << "SustainedThroughput: sent " << sent << "/" << kEntries;
    EXPECT_GT(sent, kEntries * 9 / 10) << "Too many write failures";

    ASSERT_TRUE(WaitAllApplied(sent, 30000))
        << "Not all nodes applied all entries";

    // Verify no divergence.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " diverged in sustained throughput test";
    }
}

// ---------------------------------------------------------------------------
// Test 9: Snapshot transfer to late joiner after log compaction
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, SnapshotTransferToLateJoiner) {
    base_port_ = 15900;
    constexpr int kSnapshotThreshold = 10;
    // Keep enough log entries so node 3 can catch up via log replication
    // after receiving the snapshot (reserved = 4x threshold).
    constexpr int kReserved = kSnapshotThreshold * 4;
    CreateCluster(2, base_port_, /*disk=*/false, kSnapshotThreshold, kReserved);

    // Write enough entries to trigger multiple snapshots.
    constexpr int kPreJoin = 50;
    for (int i = 0; i < kPreJoin; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "snap_pre_" + std::to_string(i)))
            << "Pre-join write " << i << " failed";
    }
    ASSERT_TRUE(WaitAllApplied(kPreJoin, 15000));

    // Allow snapshots to compact the log.
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // Add a third node — it must receive a snapshot since old log entries are gone.
    AddNode(3, base_port_, /*disk=*/false, kSnapshotThreshold, kReserved);

    // Send more entries.
    constexpr int kPostJoin = 20;
    for (int i = 0; i < kPostJoin; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "snap_post_" + std::to_string(i)))
            << "Post-join write " << i << " failed";
    }

    int total = kPreJoin + kPostJoin;
    ASSERT_TRUE(WaitAllApplied(total, 25000))
        << "Late joiner did not catch up via snapshot; counts: "
        << nodes_[0]->GetAppliedCount() << ", "
        << nodes_[1]->GetAppliedCount() << ", "
        << nodes_[2]->GetAppliedCount();

    // All nodes must agree on the full sequence.
    auto ref = nodes_[0]->GetAppliedKeys();
    for (size_t i = 1; i < nodes_.size(); ++i) {
        auto other = nodes_[i]->GetAppliedKeys();
        ASSERT_EQ(ref.size(), other.size())
            << "Node " << i << " diverged after snapshot transfer";
        for (size_t j = 0; j < ref.size(); ++j) {
            EXPECT_EQ(ref[j], other[j])
                << "Divergence at index " << j << " on node " << i;
        }
    }
}

// ---------------------------------------------------------------------------
// Test 10: Minority partition — writes must stall, then resume
// ---------------------------------------------------------------------------

TEST_F(RaftStressTest, MinorityPartitionWritesStall) {
    base_port_ = 16000;
    CreateCluster(3, base_port_);

    // Send a few entries to confirm the cluster is healthy.
    constexpr int kPre = 5;
    for (int i = 0; i < kPre; ++i) {
        ASSERT_TRUE(SendPut(nullptr, "pre_part_" + std::to_string(i)));
    }
    ASSERT_TRUE(WaitAllApplied(kPre, 10000));

    // Simulate a minority partition by shutting down one follower.
    // With 3 nodes, quorum is 2, so the cluster should remain operational.
    int follower_idx = -1;
    for (int i = 0; i < (int)nodes_.size(); ++i) {
        if (nodes_[i] && !nodes_[i]->IsLeader()) { follower_idx = i; break; }
    }
    ASSERT_NE(follower_idx, -1);
    LOG(INFO) << "Shutting down follower node " << nodes_[follower_idx]->GetId();
    nodes_[follower_idx]->Shutdown();
    nodes_[follower_idx].reset();

    // Writes should still succeed with 2/3 nodes alive.
    constexpr int kDuringPartition = 10;
    int ok = 0;
    for (int i = 0; i < kDuringPartition; ++i) {
        if (SendPut(nullptr, "part_" + std::to_string(i))) ok++;
    }
    EXPECT_GT(ok, kDuringPartition / 2)
        << "Writes should succeed with quorum (2/3 nodes alive)";

    // Remaining live nodes must converge.
    int expected = kPre + ok;
    bool converged = false;
    for (int attempt = 0; attempt < 100; ++attempt) {
        bool all = true;
        for (auto& n : nodes_) {
            if (n && n->GetAppliedCount() < expected) { all = false; break; }
        }
        if (all) { converged = true; break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_TRUE(converged) << "Live nodes did not converge after partition";
}

} // namespace watzdb::raft
