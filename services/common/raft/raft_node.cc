#include "raft_node.h"
#include "state_machine.h"
#include "services/common/system_info.h"
#include "services/common/absl_nuraft_logger.h"
#include "absl/log/log.h"

namespace watzdb::raft {
    class StateMachineProxy : public StateMachine {
    public:
        StateMachineProxy(RaftNode* node, std::shared_ptr<prometheus::Registry> reg, const std::string& name)
            : StateMachine(reg, name), node_(node) {
        }

        nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx, nuraft::buffer& data) override {
            RaftLogEntry entry;
            if (data.size() == 0)
                return nullptr;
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

    RaftNode::RaftNode(const RaftConfig& config)
        : config_(config), srv_id_(config.node_id), endpoint_(config.endpoint), name_(config.log_name),
          registry_(config.registry) {
    }

    RaftNode::~RaftNode() {
        auto st = Shutdown();
        if (!st.ok()) {
            LOG(ERROR) << "Failed to shutdown RaftNode: " << st.message();
        }
    }

    absl::Status RaftNode::Initialize() {
        if (config_.log_mode == LogMode::DISK) {
            if (config_.log_path.empty()) {
                config_.log_path = "raft_log_" + std::to_string(config_.node_id) + ".bin";
            }
        }

        sm_ = nuraft::cs_new<StateMachineProxy>(this, registry_, name_);
        smgr_ = nuraft::cs_new<StateManager>(srv_id_, endpoint_, config_.seed_endpoint, config_.log_path);

        if (config_.log_path.empty()) {
            SystemInfo::Get().SetRaftLogPath("in-memory (NuRaft)");
        } else {
            SystemInfo::Get().SetRaftLogPath(config_.log_path);
        }

        nuraft::raft_params params;
        params.heart_beat_interval_ = config_.heartbeat_interval_ms;
        params.election_timeout_lower_bound_ = config_.election_timeout_lower_ms;
        params.election_timeout_upper_bound_ = config_.election_timeout_upper_ms;
        params.snapshot_distance_ = config_.snapshot_threshold;
        params.auto_forwarding_ = config_.auto_forwarding;

        // Ensure reasonable defaults for tests to avoid crashes during node addition.
        // NuRaft can be sensitive to very short timeouts when adding nodes.
        if (params.election_timeout_lower_bound_ < 500) {
             params.election_timeout_lower_bound_ = 500;
        }
        if (params.election_timeout_upper_bound_ < 1000) {
             params.election_timeout_upper_bound_ = 1000;
        }

        nuraft::ptr<leveldb_raft::AbslNuRaftLogger> logger = nuraft::cs_new<leveldb_raft::AbslNuRaftLogger>(6);
        nuraft::asio_service::options asio_opts;
        asio_opts.thread_pool_size_ = 4;
        asio_svc_ = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);

        size_t colon = endpoint_.find(':');
        int port = (colon != std::string::npos) ? std::stoi(endpoint_.substr(colon + 1)) : 0;

        logger_ptr_ = std::dynamic_pointer_cast<nuraft::logger>(logger);
        if (config_.enable_listener) {
            if (port == 0) {
                LOG(ERROR) << "RAFT (" << srv_id_ << "): invalid endpoint '" << endpoint_ << "' (no port parsed); listener will not start";
            } else {
                listener_ = asio_svc_->create_rpc_listener(port, logger_ptr_);
                if (!listener_) {
                    LOG(ERROR) << "RAFT (" << srv_id_ << "): failed to create RPC listener on port " << port << ", endpoint '" << endpoint_ << "'";
                }
            }
        }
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
        } else {
            LOG(WARNING) << "RAFT (" << srv_id_ << "): listener not active (disabled or failed to start) for endpoint '" << endpoint_ << "'";
        }

        ctx->set_cb_func([this](nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
            if (type == nuraft::cb_func::BecomeLeader) {
                RaftStatusManager::Get().AddEvent("Became LEADER");
                auto status = RaftStatusManager::Get().GetStatus();
                status.role = "LEADER";
                RaftStatusManager::Get().UpdateStatus(status);
                auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
                if (sm_ptr)
                    sm_ptr->on_role_change(nuraft::srv_role::leader);
                if (role_change_cb_)
                    role_change_cb_(nuraft::srv_role::leader);
            } else if (type == nuraft::cb_func::BecomeFollower) {
                RaftStatusManager::Get().AddEvent("Became FOLLOWER");
                auto status = RaftStatusManager::Get().GetStatus();
                status.role = "FOLLOWER";
                RaftStatusManager::Get().UpdateStatus(status);
                auto* sm_ptr = dynamic_cast<StateMachine*>(sm_.get());
                if (sm_ptr)
                    sm_ptr->on_role_change(nuraft::srv_role::follower);
                if (role_change_cb_)
                    role_change_cb_(nuraft::srv_role::follower);
            }
            return nuraft::cb_func::ReturnCode::Ok;
        });

        return absl::OkStatus();
    }

    absl::Status RaftNode::SendEntry(const RaftLogEntry& entry) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        if (!raft_instance_->is_leader())
            return absl::FailedPreconditionError("Not the leader");

        size_t size = entry.ByteSizeLong();
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(size + 1);
        entry.SerializeToArray(buf->data(), size);
        buf->pos(size);
        buf->put((nuraft::byte)0);
        buf->pos(0);

        auto result = raft_instance_->append_entries({buf});
        if (result && result->get_accepted()) {
            return absl::OkStatus();
        }

        return absl::InternalError("Entry not accepted");
    }

    absl::Status RaftNode::JoinCluster(int32_t server_id, const std::string& endpoint) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        nuraft::srv_config srv(server_id, endpoint);
        auto result = raft_instance_->add_srv(srv);
        if (!result)
            return absl::InternalError("Failed to initiate add_srv");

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

    absl::Status RaftNode::LeaveCluster(int32_t server_id) {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");

        auto result = raft_instance_->remove_srv(server_id);
        if (!result)
            return absl::InternalError("Failed to initiate remove_srv");

        if (result->get_accepted()) {
            LOG(INFO) << "LeaveCluster: remove_srv accepted for server " << server_id;
            return absl::OkStatus();
        } else {
            auto result_code = result->get_result_code();
            LOG(ERROR) << "LeaveCluster: remove_srv failed with code " << (int)result_code;
            if (result_code == nuraft::cmd_result_code::NOT_LEADER) {
                return absl::FailedPreconditionError("Not the leader");
            }
            return absl::InternalError("remove_srv failed");
        }
    }

    int32_t RaftNode::GetId() const {
        return srv_id_;
    }

    absl::Status RaftNode::RequestLeadership() {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");
        if (raft_instance_->request_leadership()) {
            return absl::OkStatus();
        } else {
            return absl::InternalError("Failed to request leadership");
        }
    }

    absl::Status RaftNode::YieldLeadership() {
        if (!raft_instance_)
            return absl::FailedPreconditionError("RaftNode not initialized");
        raft_instance_->yield_leadership();
        return absl::OkStatus();
    }

    void RaftNode::UpdateParticipants() const {
        if (!raft_instance_)
            return;
        auto config = raft_instance_->get_config();
        for (auto& srv : config->get_servers()) {
            SystemInfo::RaftParticipant p;
            p.id = srv->get_id();
            p.endpoint = srv->get_endpoint();
            SystemInfo::Get().AddRaftParticipant(p.endpoint, p);
        }
    }

    void RaftNode::UpdateStatus() const {
        if (!raft_instance_)
            return;
        RaftStatus status = RaftStatusManager::Get().GetStatus();
        status.term = raft_instance_->get_term();
        status.commit_index = raft_instance_->get_committed_log_idx();
        if (raft_instance_->is_leader())
            status.role = "LEADER";
        else
            status.role = "FOLLOWER";
        RaftStatusManager::Get().UpdateStatus(status);
    }

    void RaftNode::SetRoleChangeCallback(std::function<void(nuraft::srv_role)> cb) {
        role_change_cb_ = cb;
    }

    RaftStatus RaftNode::GetStatus() {
        return RaftStatusManager::Get().GetStatus();
    }

    bool RaftNode::isLeader() {
        return raft_instance_ && raft_instance_->is_leader();
    }

    absl::Status RaftNode::Shutdown() {
        // Stop accepting new connections and active sessions first, then release listener resources
        if (listener_) {
            listener_->shutdown();
            listener_->stop();
            listener_.reset();
        }

        // Shutdown raft core next
        if (raft_instance_) {
            raft_instance_->shutdown();
            raft_instance_.reset();
        }

        // Ensure ASIO service is stopped after all sessions/listeners are gone
        if (asio_svc_) {
            asio_svc_->stop();
            // Wait for ASIO worker threads to finish tasks and exit
            for (int i = 0; i < 20; ++i) {
                if (asio_svc_->get_active_workers() == 0)
                    break;
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            asio_svc_.reset();
        }

        // Drop references to auxiliary components to enforce destruction order
        client_factory_.reset();
        scheduler_.reset();
        logger_ptr_.reset();
        smgr_ptr_.reset();
        sm_.reset();
        smgr_.reset();

        return absl::OkStatus();
    }
} // namespace watzdb::raft
