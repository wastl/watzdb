#include "raft_server.h"
#include "absl/log/log.h"
#include "services/common/absl_nuraft_logger.h"

namespace watzdb::raft {

RaftServer::RaftServer(int srv_id, const std::string& endpoint, nuraft::ptr<nuraft::state_machine> sm, std::shared_ptr<prometheus::Registry> reg, const std::string& name, const std::string& seed_endpoint)
    : srv_id_(srv_id), endpoint_(endpoint), name_(name), registry_(reg), sm_(sm) {

    smgr_ = nuraft::cs_new<StateManager>(srv_id, endpoint, seed_endpoint);
    SystemInfo::Get().SetRaftLogPath("in-memory (NuRaft)");

    nuraft::raft_params params;
    params.heart_beat_interval_ = 500;
    params.election_timeout_lower_bound_ = 2000;
    params.election_timeout_upper_bound_ = 4000;
    // For Node 1, allow it to become leader immediately if it's the only member.
    // For others, they should wait longer to be added, but not so long that re-election fails in tests.
    if (srv_id_ != 1) {
        params.election_timeout_lower_bound_ = 4000;
        params.election_timeout_upper_bound_ = 8000;
    }

    nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>(6);
    nuraft::asio_service::options asio_opts;
    asio_svc_ = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);

    size_t colon = endpoint_.find(':');
    int port = (colon != std::string::npos) ? std::stoi(endpoint_.substr(colon + 1)) : 0;

    logger_ptr_ = std::dynamic_pointer_cast<nuraft::logger>(logger);
    listener_ = asio_svc_->create_rpc_listener(port, logger_ptr_);
    client_factory_ = std::dynamic_pointer_cast<nuraft::rpc_client_factory>(asio_svc_);
    scheduler_ = std::dynamic_pointer_cast<nuraft::delayed_task_scheduler>(asio_svc_);
    smgr_ptr_ = std::dynamic_pointer_cast<nuraft::state_mgr>(smgr_);

    nuraft::context* ctx = new nuraft::context(
        smgr_ptr_,
        sm_,
        listener_,
        logger_ptr_,
        client_factory_,
        scheduler_,
        params);

    raft_instance_ = nuraft::cs_new<nuraft::raft_server>(ctx);

    if (listener_) {
        listener_->listen(raft_instance_);
        LOG(INFO) << "RAFT (" << srv_id_ << "): Started listening on " << endpoint_ << " (ET: " << params.election_timeout_lower_bound_ << ")";
    }

    ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        if (type == nuraft::cb_func::BecomeLeader) {
            SystemInfo::Get().AddRaftEvent("Became LEADER");
            auto status = SystemInfo::Get().GetRaftStatus();
            status.role = "LEADER";
            SystemInfo::Get().UpdateRaftStatus(status);
            auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
            if (sm_ptr) sm_ptr->on_role_change(nuraft::srv_role::leader);
            if (role_change_cb_) role_change_cb_(nuraft::srv_role::leader);
        } else if (type == nuraft::cb_func::BecomeFollower) {
            SystemInfo::Get().AddRaftEvent("Became FOLLOWER");
            auto status = SystemInfo::Get().GetRaftStatus();
            status.role = "FOLLOWER";
            SystemInfo::Get().UpdateRaftStatus(status);
            auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
            if (sm_ptr) sm_ptr->on_role_change(nuraft::srv_role::follower);
            if (role_change_cb_) role_change_cb_(nuraft::srv_role::follower);
        }
        return nuraft::cb_func::ReturnCode::Ok;
    });
}

RaftServer::~RaftServer() {
    if (raft_instance_) {
        raft_instance_->shutdown();
    }
    if (asio_svc_) {
        asio_svc_->stop();
        // Wait for worker threads
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

void RaftServer::UpdateParticipants() {
    if (!raft_instance_) return;
    auto config = raft_instance_->get_config();
    for (auto& srv : config->get_servers()) {
        SystemInfo::RaftParticipant p;
        p.id = srv->get_id();
        p.endpoint = srv->get_endpoint();
        SystemInfo::Get().AddRaftParticipant(p.endpoint, p);
    }
}

void RaftServer::UpdateStatus() {
    if (!raft_instance_) return;
    RaftStatus status = SystemInfo::Get().GetRaftStatus();
    status.term = raft_instance_->get_term();
    status.commit_index = raft_instance_->get_committed_log_idx();
    if (raft_instance_->is_leader()) status.role = "LEADER";
    else status.role = "FOLLOWER";
    SystemInfo::Get().UpdateRaftStatus(status);
}

void RaftServer::SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb) {
    role_change_cb_ = cb;
}

nuraft::ptr<nuraft::raft_server> RaftServer::GetRaftInstance() {
    return raft_instance_;
}

} // namespace watzdb::raft
