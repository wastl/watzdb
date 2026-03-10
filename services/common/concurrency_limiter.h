#ifndef WATZDB_SERVICES_COMMON_CONCURRENCY_LIMITER_H
#define WATZDB_SERVICES_COMMON_CONCURRENCY_LIMITER_H

#include <atomic>
#include <cstdint>

namespace watzdb {

/**
 * @brief A simple concurrency limiter for load shedding.
 * 
 * Rejects requests if the number of active requests exceeds a limit.
 * This is a basic form of load shedding to prevent cascading failures.
 */
class ConcurrencyLimiter {
public:
    explicit ConcurrencyLimiter(int32_t max_concurrency)
        : max_concurrency_(max_concurrency), active_requests_(0) {}

    /**
     * @brief Attempt to acquire a slot for a request.
     * @return true if slot acquired, false if limit reached.
     */
    bool TryAcquire() {
        if (max_concurrency_ <= 0) return true; // Disabled
        
        int32_t current = active_requests_.load(std::memory_order_relaxed);
        while (current < max_concurrency_) {
            if (active_requests_.compare_exchange_weak(current, current + 1,
                                                      std::memory_order_acquire,
                                                      std::memory_order_relaxed)) {
                return true;
            }
        }
        return false;
    }

    /**
     * @brief Release a slot after a request completes.
     */
    void Release() {
        if (max_concurrency_ <= 0) return;
        active_requests_.fetch_sub(1, std::memory_order_release);
    }

    int32_t active_requests() const {
        return active_requests_.load(std::memory_order_relaxed);
    }

    int32_t max_concurrency() const {
        return max_concurrency_;
    }

private:
    const int32_t max_concurrency_;
    std::atomic<int32_t> active_requests_;
};

/**
 * @brief Scoped guard for ConcurrencyLimiter.
 */
class ConcurrencyGuard {
public:
    ConcurrencyGuard(ConcurrencyLimiter* limiter) : limiter_(limiter) {
        acquired_ = limiter_->TryAcquire();
    }

    ~ConcurrencyGuard() {
        if (acquired_) {
            limiter_->Release();
        }
    }

    bool acquired() const { return acquired_; }

private:
    ConcurrencyLimiter* limiter_;
    bool acquired_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_CONCURRENCY_LIMITER_H
