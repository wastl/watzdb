#include "raft_node.h"
#include "state_machine.h"
#include "services/common/system_info.h"
#include "absl/log/log.h"

namespace watzdb::raft {

class StateMachineProxy : public StateMachine {
public:
    StateMachineProxy(RaftNode* node, std::shared_ptr<prometheus::Registry> reg, const std::string& name)
        : StateMachine(reg, name), node_(node) {}

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
        RaftLogEntry entry;
        if (data.size() == 0) return nullptr;
        if (!entry.ParseFromArray(data.data(), data.size() - 1)) {
            LOG(ERROR) << "Failed to parse RaftLogEntry at index " << log_idx;
            return nullptr;
        }

        auto status = node_->ApplyEntry(entry);
        if (!status.ok()) {
            LOG(ERROR) << "ApplyEntry failed at index " << log_idx << ": " << status.message();
        }
        
        last_committed_idx_ = log_idx;
        return nullptr;
    }

private:
    RaftNode* node_;
};

RaftNode::RaftNode(const RaftConfig& config) : config_(config) {}

RaftNode::~RaftNode() {
    Shutdown();
}

absl::Status RaftNode::Initialize() {
    auto sm_proxy = nuraft::cs_new<StateMachineProxy>(this, config_.registry, config_.log_name);
    raft_server_ = std::make_unique<RaftServer>(
        config_.node_id, config_.endpoint, sm_proxy, config_.registry, config_.log_name, config_.seed_endpoint);
    
    return absl::OkStatus();
}

absl::Status RaftNode::SendEntry(const RaftLogEntry& entry) {
    if (!raft_server_) return absl::FailedPreconditionError("RaftNode not initialized");
    
    auto raft = raft_server_->GetRaftInstance();
    if (!raft->is_leader()) return absl::FailedPreconditionError("Not the leader");

    size_t size = entry.ByteSizeLong();
    nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size + 1);
    entry.SerializeToArray(buf->data(), size);
    buf->pos(size);
    buf->put((nuraft::byte)0);
    buf->pos(0);

    auto result = raft->append_entries({buf});
    if (result && result->get_accepted()) {
        return absl::OkStatus();
    }
    
    return absl::InternalError("Entry not accepted");
}

RaftStatus RaftNode::GetStatus() {
    return SystemInfo::Get().GetRaftStatus();
}

bool RaftNode::isLeader() {
    if (!raft_server_) return false;
    return raft_server_->GetRaftInstance()->is_leader();
}

nuraft::ptr<nuraft::raft_server> RaftNode::GetRaftInstance() {
    if (!raft_server_) return nullptr;
    return raft_server_->GetRaftInstance();
}

absl::Status RaftNode::Shutdown() {
    raft_server_.reset();
    return absl::OkStatus();
}

} // namespace watzdb::raft
