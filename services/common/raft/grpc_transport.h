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

// Utilities to convert between NuRaft messages and structured protobufs
void FillProtoFromReq(const nuraft::ptr<nuraft::req_msg>& req, ::watzdb::RaftMessageRequest* out);
std::unique_ptr<nuraft::req_msg> BuildReqFromProto(const ::watzdb::RaftMessageRequest& in);

void FillProtoFromResp(const nuraft::ptr<nuraft::resp_msg>& resp, ::watzdb::RaftMessageResponse* out);
std::unique_ptr<nuraft::resp_msg> BuildRespFromProto(const ::watzdb::RaftMessageResponse& in);

class GrpcRpcListener : public nuraft::rpc_listener {
public:
    explicit GrpcRpcListener(int port);
    ~GrpcRpcListener() override;

    void listen(nuraft::ptr<nuraft::msg_handler>& handler) override;
    void stop() override;
    void shutdown() override;

    /**
     * @brief Register the RAFT service with an external gRPC ServerBuilder.
     * 
     * If this is called before listen(), GrpcRpcListener will not create
     * its own gRPC server, but will use the external one instead.
     */
    void register_with_builder(::grpc::ServerBuilder& builder);

private:
    class ServiceImpl final : public ::watzdb::RaftTransport::CallbackService, private nuraft::raft_server_handler {
    public:
        explicit ServiceImpl(GrpcRpcListener* outer) : outer_(outer) {}
        ::grpc::ServerUnaryReactor* SendMessage(::grpc::CallbackServerContext* context,
                                          const ::watzdb::RaftMessageRequest* request,
                                          ::watzdb::RaftMessageResponse* response) override;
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

class GrpcRpcClient : public nuraft::rpc_client, public std::enable_shared_from_this<GrpcRpcClient> {
public:
    GrpcRpcClient(const std::string& endpoint, uint64_t id);
    ~GrpcRpcClient() override = default;

    void send(nuraft::ptr<nuraft::req_msg>& req,
              nuraft::rpc_handler& when_done,
              uint64_t send_timeout_ms = 0) override;

    uint64_t get_id() const override { return id_; }
    bool is_abandoned() const override { return false; }

private:
    std::shared_ptr<::grpc::Channel> channel_;
    std::unique_ptr<::watzdb::RaftTransport::Stub> stub_;
    uint64_t id_;
};

class GrpcRpcClientFactory : public nuraft::rpc_client_factory {
public:
    GrpcRpcClientFactory() = default;
    ~GrpcRpcClientFactory() override = default;

    nuraft::ptr<nuraft::rpc_client> create_client(const std::string& endpoint) override;
};

// Minimal scheduler using std::thread timers
class SimpleDelayedTaskScheduler : public nuraft::delayed_task_scheduler {
public:
    SimpleDelayedTaskScheduler();
    ~SimpleDelayedTaskScheduler() override;
    void schedule(nuraft::ptr<nuraft::delayed_task>& task, int32_t milliseconds) override;

private:
    void cancel_impl(nuraft::ptr<nuraft::delayed_task>& task) override;
    void worker();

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
