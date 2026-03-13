#include "distributed_lock.h"
#include "absl/log/log.h"

namespace watzdb::raft {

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

} // namespace watzdb::raft
