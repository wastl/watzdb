/**
 * @file grpc_transport.h
 * @brief gRPC-based transport implementation for NuRaft.
 */

#ifndef WATZDB_SERVICES_COMMON_RAFT_GRPC_TRANSPORT_H
#define WATZDB_SERVICES_COMMON_RAFT_GRPC_TRANSPORT_H

#include <libnuraft/nuraft.hxx>
#include <libnuraft/rpc_listener.hxx>
#include <libnuraft/rpc_cli.hxx>
#include <libnuraft/rpc_cli_factory.hxx>
#include <libnuraft/delayed_task_scheduler.hxx>
#include <libnuraft/raft_server_handler.hxx>

#include <grpcpp/grpcpp.h>
#include "raft.grpc.pb.h"

#include <atomic>
#include <thread>
#include <unordered_map>
#include <mutex>

#include <condition_variable>
#include <queue>

namespace watzdb::raft {


/**
 * @brief gRPC implementation of nuraft::rpc_listener.
 * 
 * This class hosts a gRPC server that listens for incoming RAFT messages
 * and dispatches them to the registered NuRaft message handler.
 */
class GrpcRpcListener : public nuraft::rpc_listener {
public:
    /**
     * @brief Constructor for GrpcRpcListener.
     * @param port The port to listen on.
     */
    explicit GrpcRpcListener(int port);

    /** @brief Destructor for GrpcRpcListener. */
    ~GrpcRpcListener() override;

    /**
     * @brief Starts listening for incoming RPC calls.
     * @param handler The NuRaft message handler to dispatch requests to.
     */
    void listen(nuraft::ptr<nuraft::msg_handler>& handler) override;

    /** @brief Stops the RPC listener and shuts down the gRPC server if owned. */
    void stop() override;

    /** @brief Shuts down the RPC listener. */
    void shutdown() override;

    /**
     * @brief Register the RAFT service with an external gRPC ServerBuilder.
     * 
     * If this is called before listen(), GrpcRpcListener will not create
     * its own gRPC server, but will use the external one instead. This is
     * used to host RAFT and application services on the same port.
     * @param builder The external gRPC ServerBuilder.
     */
    void register_with_builder(::grpc::ServerBuilder& builder);

    /** @brief Returns true if an external gRPC server is used. */
    bool is_external() const { return external_server_.load(); }

private:
    /** @brief Inner implementation of the gRPC service. */
    class ServiceImpl final : public ::watzdb::RaftTransport::CallbackService, private nuraft::raft_server_handler {
    public:
        explicit ServiceImpl(GrpcRpcListener* outer) : outer_(outer) {}

        template <typename ProtoReq, typename ProtoResp>
        ::grpc::ServerUnaryReactor* process_rpc(::grpc::CallbackServerContext* context,
                                                const ProtoReq* request,
                                                ProtoResp* response,
                                                auto build_req_func,
                                                auto fill_resp_func) {
            auto* reactor = context->DefaultReactor();
            if (!outer_->handler_) {
                reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
                return reactor;
            }
            auto req = build_req_func(*request);
            if (!req) {
                reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
                return reactor;
            }
            auto resp_res = nuraft::raft_server_handler::process_req(dynamic_cast<nuraft::raft_server*>(outer_->handler_.get()), *req);
            if (resp_res) {
                fill_resp_func(resp_res, response);
            }
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }

        /** @brief Implementation of the SendMessage gRPC method. */
        ::grpc::ServerUnaryReactor* SendMessage(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftMessageRequest* request,
                                          ::watzdb::RaftMessageResponse* response) override;

        ::grpc::ServerUnaryReactor* AppendEntries(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftAppendEntriesRequest* request,
                                          ::watzdb::RaftAppendEntriesResponse* response) override;

        ::grpc::ServerUnaryReactor* RequestVote(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftRequestVoteRequest* request,
                                          ::watzdb::RaftRequestVoteResponse* response) override;

        ::grpc::ServerUnaryReactor* InstallSnapshot(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftInstallSnapshotRequest* request,
                                          ::watzdb::RaftInstallSnapshotResponse* response) override;

        ::grpc::ServerUnaryReactor* AddServer(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftAddServerRequest* request,
                                          ::watzdb::RaftAddServerResponse* response) override;

        ::grpc::ServerUnaryReactor* RemoveServer(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftRemoveServerRequest* request,
                                          ::watzdb::RaftRemoveServerResponse* response) override;

        ::grpc::ServerUnaryReactor* SyncLog(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftSyncLogRequest* request,
                                          ::watzdb::RaftSyncLogResponse* response) override;

        ::grpc::ServerUnaryReactor* JoinCluster(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftJoinClusterInternalRequest* request,
                                          ::watzdb::RaftJoinClusterInternalResponse* response) override;

        ::grpc::ServerUnaryReactor* LeaveCluster(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftLeaveClusterInternalRequest* request,
                                          ::watzdb::RaftLeaveClusterInternalResponse* response) override;

        ::grpc::ServerUnaryReactor* Ping(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftPingRequest* request,
                                          ::watzdb::RaftPingResponse* response) override;

        ::grpc::ServerUnaryReactor* PreVote(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftPreVoteRequest* request,
                                          ::watzdb::RaftPreVoteResponse* response) override;
    private:
        GrpcRpcListener* outer_;
    };

    ::grpc::ServerBuilder builder_;
    std::unique_ptr<::grpc::Server> server_;
    ServiceImpl service_;
    std::atomic<bool> running_{false};
    std::atomic<bool> external_server_{false};
    int port_;
    std::mutex mu_;
    nuraft::ptr<nuraft::msg_handler> handler_;
};

/**
 * @brief gRPC implementation of nuraft::rpc_client.
 * 
 * Used by a NuRaft node to send messages to peers over gRPC.
 */
class GrpcRpcClient : public nuraft::rpc_client, public std::enable_shared_from_this<GrpcRpcClient> {
public:
    /**
     * @brief Constructor for GrpcRpcClient.
     * @param endpoint The endpoint (host:port) of the peer.
     * @param id The ID of the peer.
     */
    GrpcRpcClient(const std::string& endpoint, uint64_t id);

    /** @brief Destructor for GrpcRpcClient. */
    ~GrpcRpcClient() override = default;

    /**
     * @brief Sends a NuRaft request message to the peer.
     * @param req The request message to send.
     * @param when_done Callback to invoke when the response is received or an error occurs.
     * @param send_timeout_ms Optional timeout for the RPC call.
     */
    void send(nuraft::ptr<nuraft::req_msg>& req,
              nuraft::rpc_handler& when_done,
              uint64_t send_timeout_ms = 0) override;

    /** @brief Gets the ID of this client. */
    uint64_t get_id() const override { return id_; }

    /** @brief Returns true if the client is abandoned. */
    bool is_abandoned() const override { return false; }

private:
    std::shared_ptr<::grpc::Channel> channel_;
    std::unique_ptr<::watzdb::RaftTransport::Stub> stub_;
    uint64_t id_;
};

/**
 * @brief Factory class for creating GrpcRpcClient instances.
 */
class GrpcRpcClientFactory : public nuraft::rpc_client_factory {
public:
    GrpcRpcClientFactory() = default;
    ~GrpcRpcClientFactory() override = default;

    /**
     * @brief Creates a new GrpcRpcClient for the given endpoint.
     * @param endpoint The peer endpoint.
     * @return A pointer to the created nuraft::rpc_client.
     */
    nuraft::ptr<nuraft::rpc_client> create_client(const std::string& endpoint) override;
};

/**
 * @brief Minimal scheduler for NuRaft using a background thread and priority queue.
 */
class SimpleDelayedTaskScheduler : public nuraft::delayed_task_scheduler {
public:
    /** @brief Constructor for SimpleDelayedTaskScheduler. */
    SimpleDelayedTaskScheduler();

    /** @brief Destructor for SimpleDelayedTaskScheduler. */
    ~SimpleDelayedTaskScheduler() override;

    /**
     * @brief Schedules a task to be executed after a delay.
     * @param task The task to schedule.
     * @param milliseconds The delay in milliseconds.
     */
    void schedule(nuraft::ptr<nuraft::delayed_task>& task, int32_t milliseconds) override;

private:
    /** @brief Implementation of task cancellation. */
    void cancel_impl(nuraft::ptr<nuraft::delayed_task>& task) override;

    /** @brief Worker thread function that executes scheduled tasks. */
    void worker();

    /** @brief Represents a scheduled task entry. */
    struct TaskEntry {
        std::chrono::steady_clock::time_point expire_at;
        nuraft::ptr<nuraft::delayed_task> task;
        bool operator>(const TaskEntry& other) const {
            return expire_at > other.expire_at;
        }
    };

    std::priority_queue<TaskEntry, std::vector<TaskEntry>, std::greater<TaskEntry>> tasks_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::thread worker_thread_;
    std::atomic<bool> stop_{false};
};

} // namespace watzdb::raft

#endif // WATZDB_SERVICES_COMMON_RAFT_GRPC_TRANSPORT_H
