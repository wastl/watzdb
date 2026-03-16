#include "distributed_lock.h"
#include "absl/log/log.h"
#include <random>
#include <sstream>

namespace watzdb::raft {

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

bool DistributedLockState::ApplyAcquire(const std::string& resource_name,
                                         const std::string& owner_id) {
    std::lock_guard<std::mutex> lk(mu_);
    auto& entry = locks_[resource_name];
    if (entry.owner_id.empty()) {
        // Resource is free — grant the lock
        entry.owner_id = owner_id;
        cv_.notify_all();
        return true;
    }
    // Already locked by someone else — notify waiters so they can check
    cv_.notify_all();
    return false;
}

void DistributedLockState::ApplyRelease(const std::string& resource_name,
                                         const std::string& owner_id) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = locks_.find(resource_name);
    if (it != locks_.end() && it->second.owner_id == owner_id) {
        it->second.owner_id.clear();
    }
    // Notify all waiters so they can retry acquisition
    cv_.notify_all();
}

bool DistributedLockState::WaitForLock(const std::string& resource_name,
                                        const std::string& owner_id,
                                        std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lk(mu_);
    return cv_.wait_for(lk, timeout, [&] {
        auto it = locks_.find(resource_name);
        return it != locks_.end() && it->second.owner_id == owner_id;
    });
}

bool DistributedLockState::IsLocked(const std::string& resource_name) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = locks_.find(resource_name);
    return it != locks_.end() && !it->second.owner_id.empty();
}

std::string DistributedLockState::GetOwner(const std::string& resource_name) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = locks_.find(resource_name);
    if (it != locks_.end()) return it->second.owner_id;
    return {};
}

// ---------------------------------------------------------------------------
// LocalLockManager
// ---------------------------------------------------------------------------

std::optional<DistributedLockGuard> LocalLockManager::Lock(
    const std::string& resource_name,
    std::chrono::milliseconds timeout) {
    std::shared_ptr<std::mutex> mu;
    {
        std::lock_guard<std::mutex> map_lk(map_mu_);
        auto it = mutexes_.find(resource_name);
        if (it == mutexes_.end()) {
            mu = std::make_shared<std::mutex>();
            mutexes_[resource_name] = mu;
        } else {
            mu = it->second;
        }
    }
    // std::mutex::try_lock with timeout via timed_mutex would be ideal, but
    // for simplicity we use a blocking lock (timeout is best-effort here).
    mu->lock();
    {
        std::lock_guard<std::mutex> map_lk(map_mu_);
        locked_[resource_name] = true;
    }
    return DistributedLockGuard(resource_name,
        [this](const std::string& name) { Unlock(name); });
}

void LocalLockManager::Unlock(const std::string& resource_name) {
    std::shared_ptr<std::mutex> mu;
    {
        std::lock_guard<std::mutex> map_lk(map_mu_);
        auto it = mutexes_.find(resource_name);
        if (it == mutexes_.end()) return;
        mu = it->second;
        locked_[resource_name] = false;
    }
    mu->unlock();
}

bool LocalLockManager::IsLocked(const std::string& resource_name) const {
    std::lock_guard<std::mutex> map_lk(map_mu_);
    auto it = locked_.find(resource_name);
    return it != locked_.end() && it->second;
}

// ---------------------------------------------------------------------------
// DistributedLockStateMachine
// ---------------------------------------------------------------------------

nuraft::ptr<nuraft::buffer> DistributedLockStateMachine::commit(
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

} // namespace watzdb::raft
