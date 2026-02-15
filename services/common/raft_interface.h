#ifndef WATZDB_SERVICES_COMMON_RAFT_INTERFACE_H
#define WATZDB_SERVICES_COMMON_RAFT_INTERFACE_H

#include <libnuraft/nuraft.hxx>
#include <vector>

namespace watzdb {

class RaftInterface {
public:
    virtual ~RaftInterface() = default;

    virtual bool is_leader() const = 0;
    virtual int32_t get_leader() const = 0;
    virtual nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> append_entries(const std::vector<nuraft::ptr<nuraft::buffer>>& logs) = 0;
    virtual nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> add_srv(const nuraft::srv_config& srv) = 0;
    virtual nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> remove_srv(const int srv_id) = 0;
};

class RaftServerWrapper : public RaftInterface {
public:
    explicit RaftServerWrapper(nuraft::ptr<nuraft::raft_server> raft) : raft_(raft) {}

    bool is_leader() const override {
        return raft_ && raft_->is_leader();
    }

    int32_t get_leader() const override {
        return raft_ ? raft_->get_leader() : -1;
    }

    nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> append_entries(const std::vector<nuraft::ptr<nuraft::buffer>>& logs) override {
        if (!raft_) return nullptr;
        return raft_->append_entries(logs);
    }

    nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> add_srv(const nuraft::srv_config& srv) override {
        if (!raft_) return nullptr;
        return raft_->add_srv(srv);
    }

    nuraft::ptr<nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>> remove_srv(const int srv_id) override {
        if (!raft_) return nullptr;
        return raft_->remove_srv(srv_id);
    }

private:
    nuraft::ptr<nuraft::raft_server> raft_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_RAFT_INTERFACE_H
