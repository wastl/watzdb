#ifndef WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H
#define WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H

#include <string>
#include <vector>
#include <mutex>
#include <sstream>
#include <iomanip>
#include <chrono>

namespace watzdb {

/**
 * @brief Represents a single event in the RAFT history.
 */
struct RaftEvent {
    /** @brief Timestamp of the event. */
    std::string time;
    /** @brief Description of the event. */
    std::string event;
};

/**
 * @brief Holds the current status and historical events of a RAFT node.
 */
struct RaftStatus {
    /** @brief Current RAFT term. */
    int term = 0;
    /** @brief Index of the last committed log entry. */
    int commit_index = 0;
    /** @brief Number of elections this node has participated in. */
    int election_count = 0;
    /** @brief Current role of the node (e.g., LEADER, FOLLOWER). */
    std::string role;
    /** @brief Historical events (last 20). */
    std::vector<RaftEvent> events;

    /**
     * @brief Add a new event to the history.
     * @param event Description of the event.
     */
    void add_event(const std::string& event) {
        auto now = std::chrono::system_clock::now();
        auto in_time_t = std::chrono::system_clock::to_time_t(now);
        std::stringstream ss;
        ss << std::put_time(std::localtime(&in_time_t), "%Y-%m-%d %X");
        events.push_back({ss.str(), event});
        if (events.size() > 20) {
            events.erase(events.begin());
        }
    }
};

/**
 * @brief Singleton manager for RAFT status and events.
 * 
 * Provides thread-safe access to the RAFT status across the application.
 */
class RaftStatusManager {
public:
    /** @brief Get the singleton instance. */
    static RaftStatusManager& Get() {
        static RaftStatusManager instance;
        return instance;
    }

    /**
     * @brief Update the current RAFT status.
     * @param status New status to set.
     */
    void UpdateStatus(const RaftStatus& status) {
        std::lock_guard<std::mutex> lock(mutex_);
        status_ = status;
    }

    /**
     * @brief Get the current RAFT status.
     * @return Current status.
     */
    RaftStatus GetStatus() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return status_;
    }

    /**
     * @brief Add an event to the RAFT status.
     * @param event Description of the event.
     */
    void AddEvent(const std::string& event) {
        std::lock_guard<std::mutex> lock(mutex_);
        status_.add_event(event);
    }

private:
    RaftStatusManager() = default;
    mutable std::mutex mutex_;
    RaftStatus status_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_RAFT_RAFT_STATUS_H
