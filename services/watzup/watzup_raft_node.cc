#include "watzup_raft_node.h"
#include "absl/log/log.h"
#include <chrono>
#include <sstream>
#include <random>

namespace watzdb {

// ---------------------------------------------------------------------------
// Helper: generate a unique owner ID for a lock attempt
// ---------------------------------------------------------------------------
static std::string GenerateOwnerId() {
    static std::mt19937_64 rng(std::random_device{}());
    static std::mutex mu;
    std::lock_guard<std::mutex> lk(mu);
    uint64_t v = rng();
    char buf[32];
    snprintf(buf, sizeof(buf), "%016llx", (unsigned long long)v);
    return std::string(buf);
}

// ---------------------------------------------------------------------------
// WatzupStateMachine
// ---------------------------------------------------------------------------

nuraft::ptr<nuraft::buffer> WatzupStateMachine::commit(
        const nuraft::ulong log_idx, nuraft::buffer& data) {
    RaftAppLogEntry entry;
    if (data.size() > 0) {
        bool parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size()));
        if (!parsed && data.size() > 0 && data.data()[data.size()-1] == 0) {
            parsed = entry.ParseFromArray(data.data(), static_cast<int>(data.size()-1));
        }
        if (parsed) {
            if (entry.type() == RaftAppLogEntry::LOCK_ACQUIRE) {
                const auto& req = entry.lock_request();
                bool granted = lock_state_.ApplyAcquire(req.resource_name(), req.owner_id());
                LOG(INFO) << "DistributedLock ACQUIRE resource=" << req.resource_name()
                          << " owner=" << req.owner_id()
                          << (granted ? " GRANTED" : " QUEUED");
            } else if (entry.type() == RaftAppLogEntry::LOCK_RELEASE) {
                const auto& req = entry.lock_request();
                lock_state_.ApplyRelease(req.resource_name(), req.owner_id());
                LOG(INFO) << "DistributedLock RELEASE resource=" << req.resource_name()
                          << " owner=" << req.owner_id();
            }
        }
    }

    last_committed_idx_ = log_idx;
    apply_cv_.notify_all();
    return nullptr;
}

std::string WatzupStateMachine::SerializeSnapshot() {
    // Lock state is transient (locks should not survive restarts).
    // Return empty snapshot — locks will be re-acquired after restart.
    return std::string();
}

absl::Status WatzupStateMachine::ApplySnapshot(
        const std::string& /*bytes*/, uint64_t last_idx, uint64_t /*last_term*/) {
    last_committed_idx_ = last_idx;
    return absl::OkStatus();
}

// ---------------------------------------------------------------------------
// WatzupRaftNode
// ---------------------------------------------------------------------------

WatzupRaftNode::WatzupRaftNode(const raft::RaftConfig& config,
                               std::shared_ptr<WatzupStateMachine> sm)
    : raft::RaftNode(config), sm_(std::move(sm)) {}

nuraft::ptr<nuraft::state_machine> WatzupRaftNode::CreateStateMachine() {
    return sm_;
}

std::string WatzupRaftNode::SerializeSnapshot() {
    return sm_->SerializeSnapshot();
}

absl::Status WatzupRaftNode::ApplySnapshot(
        const std::string& bytes, uint64_t last_idx, uint64_t last_term) {
    return sm_->ApplySnapshot(bytes, last_idx, last_term);
}

bool WatzupRaftNode::SubmitLockEntry(RaftAppLogEntry::Type type,
                                      const std::string& resource_name,
                                      const std::string& owner_id) {
    RaftAppLogEntry entry;
    entry.set_type(type);
    auto* req = entry.mutable_lock_request();
    req->set_resource_name(resource_name);
    req->set_owner_id(owner_id);

    auto status = SendEntry(entry);
    if (!status.ok()) {
        // Log but do not treat as fatal — NuRaft may return a transient error
        // (e.g. NOT_LEADER briefly after election) even when the entry is
        // committed. The caller will wait on the lock state and retry if needed.
        LOG(WARNING) << "WatzupRaftNode: SendEntry returned non-OK for "
                     << (type == RaftAppLogEntry::LOCK_ACQUIRE ? "LOCK_ACQUIRE" : "LOCK_RELEASE")
                     << " resource=" << resource_name << ": " << status.message();
    }
    return true;
}

std::optional<raft::DistributedLockGuard> WatzupRaftNode::Lock(
        const std::string& resource_name,
        std::chrono::milliseconds timeout) {
    const std::string owner_id = GenerateOwnerId();
    const auto deadline = std::chrono::steady_clock::now() + timeout;

    while (std::chrono::steady_clock::now() < deadline) {
        // Submit LOCK_ACQUIRE to Raft — serialized across all nodes
        if (!SubmitLockEntry(RaftAppLogEntry::LOCK_ACQUIRE, resource_name, owner_id)) {
            return std::nullopt;
        }

        // Wait for the state machine to confirm we hold the lock
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining <= std::chrono::milliseconds(0)) break;

        // Use a short wait per attempt so we can retry if another owner got it first
        auto wait_time = std::min(remaining, std::chrono::milliseconds(500));
        bool acquired = sm_->LockState().WaitForLock(resource_name, owner_id, wait_time);
        if (acquired) {
            // Return RAII guard that captures owner_id for correct release
            return raft::DistributedLockGuard(
                resource_name,
                [this, owner_id](const std::string& name) {
                    this->UnlockWithOwner(name, owner_id);
                });
        }
        // Lock was not granted (another owner holds it) — retry
        LOG(INFO) << "DistributedLock: resource=" << resource_name
                  << " busy, retrying (owner=" << owner_id << ")";
    }

    LOG(WARNING) << "DistributedLock: timed out acquiring resource=" << resource_name;
    return std::nullopt;
}

void WatzupRaftNode::Unlock(const std::string& resource_name) {
    std::string owner_id = sm_->LockState().GetOwner(resource_name);
    if (owner_id.empty()) {
        LOG(WARNING) << "DistributedLock: Unlock called on unlocked resource=" << resource_name;
        return;
    }
    SubmitLockEntry(RaftAppLogEntry::LOCK_RELEASE, resource_name, owner_id);
}

void WatzupRaftNode::UnlockWithOwner(const std::string& resource_name,
                                      const std::string& owner_id) {
    SubmitLockEntry(RaftAppLogEntry::LOCK_RELEASE, resource_name, owner_id);
}

bool WatzupRaftNode::IsLocked(const std::string& resource_name) const {
    return sm_->LockState().IsLocked(resource_name);
}

} // namespace watzdb
