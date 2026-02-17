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
    
    if (config_.log_mode == LogMode::DISK) {
        if (config_.log_path.empty()) {
            config_.log_path = "raft_log_" + std::to_string(config_.node_id) + ".bin";
        }
    }

    raft_server_ = std::make_unique<RaftServer>(config_, sm_proxy);
    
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

absl::Status RaftNode::JoinCluster(int32_t server_id, const std::string& endpoint) {
    if (!raft_server_) return absl::FailedPreconditionError("RaftNode not initialized");
    
    auto raft = raft_server_->GetRaftInstance();
    if (!raft) return absl::InternalError("Raft instance not available");

    // We don't check for leader here, because if we are not leader, 
    // NuRaft will return an error or we should have forwarded the request.
    // However, usually only leaders can add members.
    
    nuraft::srv_config srv(server_id, endpoint);
    auto result = raft->add_srv(srv);
    if (!result) return absl::InternalError("Failed to initiate add_srv");

    if (result->get_accepted()) {
        LOG(INFO) << "JoinCluster: add_srv accepted for server " << server_id << " at " << endpoint;
        return absl::OkStatus();
    } else {
        auto result_code = result->get_result_code();
        LOG(ERROR) << "JoinCluster: add_srv failed with code " << (int)result_code;
        if (result_code == nuraft::cmd_result_code::NOT_LEADER) {
            return absl::FailedPreconditionError("Not the leader");
        }
        return absl::InternalError("add_srv failed");
    }
}

RaftStatus RaftNode::GetStatus() {
    return RaftStatusManager::Get().GetStatus();
}

bool RaftNode::isLeader() {
    if (!raft_server_) return false;
    auto raft = raft_server_->GetRaftInstance();
    return raft && raft->is_leader();
}

absl::Status RaftNode::Shutdown() {
    raft_server_.reset();
    return absl::OkStatus();
}

} // namespace watzdb::raft
