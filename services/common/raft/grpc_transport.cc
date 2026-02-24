#include "grpc_transport.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "raft.pb.h"
#include "services/common/interceptor/interceptor.h"
#include <libnuraft/buffer_serializer.hxx>
#include <libnuraft/resp_msg.hxx>
#include <libnuraft/raft_server_handler.hxx>
#include <chrono>

namespace watzdb::raft {
    // Apache 2.0 Notice: The following serialization logic is derived from
    // NuRaft's ASIO transport implementation (`asio_service.cxx`) to ensure
    // wire compatibility, with minimal subset implemented here.
    // See: https://github.com/eBay/NuRaft (Apache-2.0 License)

    namespace {
        constexpr size_t RPC_REQ_HEADER_SIZE = (4 * 3 + 8 * 5 + 1 * 2);
        constexpr size_t RPC_RESP_HEADER_SIZE = (4 * 3 + 8 * 3 + 1 * 3);
        constexpr size_t CRC_FLAGS_LEN = 8;
        constexpr uint32_t INCLUDE_META = 0x1;
        constexpr uint32_t INCLUDE_HINT = 0x2; // resp only
        constexpr uint32_t INCLUDE_LOG_TIMESTAMP = 0x4;
        constexpr uint32_t CRC_ON_ENTIRE_MESSAGE = 0x8;
        constexpr uint32_t CRC_ON_PAYLOAD = 0x10;
        constexpr uint32_t INCLUDE_RESULT_CODE = 0x20; // resp only

        nuraft::msg_type get_resp_type(nuraft::msg_type req_type) {
            switch (req_type) {
            case nuraft::request_vote_request: return nuraft::request_vote_response;
            case nuraft::append_entries_request: return nuraft::append_entries_response;
            case nuraft::add_server_request: return nuraft::add_server_response;
            case nuraft::remove_server_request: return nuraft::remove_server_response;
            case nuraft::sync_log_request: return nuraft::sync_log_response;
            case nuraft::join_cluster_request: return nuraft::join_cluster_response;
            case nuraft::leave_cluster_request: return nuraft::leave_cluster_response;
            case nuraft::install_snapshot_request: return nuraft::install_snapshot_response;
            case nuraft::ping_request: return nuraft::ping_response;
            case nuraft::pre_vote_request: return nuraft::pre_vote_response;
            case nuraft::priority_change_request: return nuraft::priority_change_response;
            case nuraft::reconnect_request: return nuraft::reconnect_response;
            case nuraft::custom_notification_request: return nuraft::custom_notification_response;
            default:
                // For other/unknown types, attempt +1 heuristic if it looks like a request (even number?)
                // Actually, NuRaft requests are mostly even/odd pairs.
                // Let's just return append_entries_response as safest bet if completely unknown
                return nuraft::append_entries_response;
            }
        }
    }

    void FillProtoFromReq(const nuraft::ptr<nuraft::req_msg>& req, ::watzdb::RaftMessageRequest* out) {
        if (!out)
            return;
        out->Clear();
        out->set_type((int32_t)req->get_type());
        out->set_src(req->get_src());
        out->set_dst(req->get_dst());
        out->set_term(req->get_term());
        out->set_last_log_term(req->get_last_log_term());
        out->set_last_log_idx(req->get_last_log_idx());
        out->set_commit_idx(req->get_commit_idx());

        for (auto& entry : req->log_entries()) {
            ::watzdb::NuRaftLogEntryWire* e = out->add_entries();
            e->set_term(entry->get_term());
            e->set_val_type((uint32_t)entry->get_val_type());
            e->set_timestamp(entry->get_timestamp());
            watzdb::RaftLogEntry app;
            const void* data = entry->get_buf().data_begin();
            size_t len = entry->get_buf().size();
            if (len > 0 && app.ParseFromArray(data, (int)len)) {
                *e->mutable_app_log() = app;
            } else {
                e->set_raw(std::string((const char*)data, len));
            }
        }
    }

    std::unique_ptr<nuraft::req_msg> BuildReqFromProto(const ::watzdb::RaftMessageRequest& in) {
        auto req = std::make_unique<nuraft::req_msg>(
            in.term(), (nuraft::msg_type)in.type(), in.src(), in.dst(),
            in.last_log_term(), in.last_log_idx(), in.commit_idx());

        for (const auto& e : in.entries()) {
            std::string bytes;
            if (e.has_app_log()) {
                e.app_log().SerializeToString(&bytes);
            } else if (e.has_raw()) {
                bytes = e.raw();
            }
            nuraft::ptr<nuraft::buffer> data_buf = nuraft::buffer::alloc(bytes.size());
            if (!bytes.empty()) {
                ::memcpy(data_buf->data_begin(), bytes.data(), bytes.size());
            }
            data_buf->pos(0);
            auto le = nuraft::cs_new<nuraft::log_entry>(
                e.term(), data_buf, (nuraft::log_val_type)e.val_type(), e.timestamp());
            req->log_entries().push_back(le);
        }
        return req;
    }

    void FillProtoFromResp(const nuraft::ptr<nuraft::resp_msg>& resp, ::watzdb::RaftMessageResponse* out) {
        if (!out)
            return;
        out->Clear();
        out->set_type((int32_t)resp->get_type());
        out->set_src(resp->get_src());
        out->set_dst(resp->get_dst());
        out->set_term(resp->get_term());
        out->set_next_idx(resp->get_next_idx());
        out->set_accepted(resp->get_accepted());
        out->set_result_code((int32_t)resp->get_result_code());
        out->set_next_batch_size_hint_in_bytes(resp->get_next_batch_size_hint_in_bytes());
    }

    std::unique_ptr<nuraft::resp_msg> BuildRespFromProto(const ::watzdb::RaftMessageResponse& in) {
        auto resp = std::make_unique<nuraft::resp_msg>(
            in.term(), (nuraft::msg_type)in.type(), in.src(), in.dst(),
            in.next_idx(), in.accepted());
        resp->set_result_code((nuraft::cmd_result_code)in.result_code());
        resp->set_next_batch_size_hint_in_bytes(in.next_batch_size_hint_in_bytes());
        return resp;
    }

    GrpcRpcListener::GrpcRpcListener(int port)
        : service_(this), port_(port) {
    }

    GrpcRpcListener::~GrpcRpcListener() {
        shutdown();
    }

    void GrpcRpcListener::listen(nuraft::ptr<nuraft::msg_handler>& handler) {
        std::lock_guard lk(mu_);
        handler_ = handler;
        if (running_)
            return;

        if (external_server_) {
            running_ = true;
            LOG(INFO) << "gRPC RAFT listener ready (externally managed)";
            return;
        }

        std::string address = std::string("0.0.0.0:") + std::to_string(port_);
        builder_.AddListeningPort(address, ::grpc::InsecureServerCredentials());
        builder_.SetMaxReceiveMessageSize(1024 * 1024 * 100);
        builder_.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        builder_.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        builder_.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, 5000);
        builder_.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        builder_.RegisterService(&service_);
        server_ = builder_.BuildAndStart();
        if (server_) {
            running_ = true;
            LOG(INFO) << "gRPC RAFT listener started on " << address;
        } else {
            LOG(ERROR) << "Failed to start gRPC RAFT listener on " << address;
        }
    }

    void GrpcRpcListener::stop() {
        std::lock_guard lk(mu_);
        if (external_server_) {
            running_ = false;
            return;
        }
        if (server_) {
            server_->Shutdown(std::chrono::system_clock::now());
            server_.reset();
            running_ = false;
        }
    }

    void GrpcRpcListener::shutdown() {
        stop();
    }

    void GrpcRpcListener::register_with_builder(::grpc::ServerBuilder& builder) {
        std::lock_guard lk(mu_);
        builder.RegisterService(&service_);
        external_server_ = true;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::SendMessage(::grpc::CallbackServerContext* context,
                                                                          const ::watzdb::RaftMessageRequest* request,
                                                                          ::watzdb::RaftMessageResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            LOG(ERROR) << "gRPC RAFT: No handler registered";
            // Attempt to build request to get type for response synthesis
            auto req = BuildReqFromProto(*request);
            nuraft::msg_type resp_type = nuraft::msg_type::append_entries_response;
            if (req)
                resp_type = get_resp_type(req->get_type());

            // Return a FAILED response to let peer handle it gracefully
            nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(
                req ? req->get_term() : 0, resp_type, req ? req->get_dst() : -1, req ? req->get_src() : -1, 0L, false);
            resp->set_result_code(nuraft::cmd_result_code::FAILED);
            FillProtoFromResp(resp, response);
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }

        auto req = BuildReqFromProto(*request);
        if (!req) {
            LOG(ERROR) << "gRPC RAFT: Failed to build request from proto";
            // Respond with FAILED so that sender can retry/backoff instead of transport error
            nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(
                0, nuraft::msg_type::append_entries_response, -1, -1, 0L, false);
            resp->set_result_code(nuraft::cmd_result_code::BAD_REQUEST);
            FillProtoFromResp(resp, response);
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }

        nuraft::ptr<nuraft::req_msg> req_ptr(req.release());
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            LOG(ERROR) << "gRPC RAFT: Handler is not a raft_server instance";
            // Return FAILED so peer treats it as RAFT-level failure
            nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(
                req_ptr->get_term(), get_resp_type(req_ptr->get_type()), req_ptr->get_dst(), req_ptr->get_src(), 0L,
                false);
            resp->set_result_code(nuraft::cmd_result_code::FAILED);
            FillProtoFromResp(resp, response);
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }

        auto resp_res = process_req(srv, *req_ptr);
        if (!resp_res) {
            // Create a generic FAILED response preserving src/dst to avoid null-response path in NuRaft
            nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(
                req_ptr->get_term(), get_resp_type(req_ptr->get_type()), req_ptr->get_dst(), req_ptr->get_src(), 0L,
                false);
            resp->set_result_code(nuraft::cmd_result_code::FAILED);
            FillProtoFromResp(resp, response);
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }

        FillProtoFromResp(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    GrpcRpcClient::GrpcRpcClient(const std::string& endpoint, uint64_t id)
        : id_(id) {
        ::grpc::ChannelArguments args;
        args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
        args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 10000);
        args.SetInt(GRPC_ARG_HTTP2_MIN_SENT_PING_INTERVAL_WITHOUT_DATA_MS, 10000);

        std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> interceptors;
        interceptors.push_back(std::make_unique<ClientTracingInterceptorFactory>());

        channel_ = ::grpc::experimental::CreateCustomChannelWithInterceptors(
            endpoint, ::grpc::InsecureChannelCredentials(), args, std::move(interceptors));
        stub_ = ::watzdb::RaftTransport::NewStub(channel_);
    }

    void GrpcRpcClient::send(nuraft::ptr<nuraft::req_msg>& req,
                             nuraft::rpc_handler& when_done,
                             uint64_t send_timeout_ms) {
        auto* request = new ::watzdb::RaftMessageRequest();
        FillProtoFromReq(req, request);

        auto* reply = new ::watzdb::RaftMessageResponse();
        auto* context = new ::grpc::ClientContext();
        if (send_timeout_ms) {
            auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(send_timeout_ms);
            context->set_deadline(deadline);
        }

        // Capture the request to use in when_done if needed (e.g. for exception)
        auto local_req = req;

        stub_->async()->SendMessage(context, request, reply,
                                    [request, reply, context, when_done, local_req](::grpc::Status status) {
                                        std::unique_ptr<::watzdb::RaftMessageRequest> req_ptr(request);
                                        std::unique_ptr<::watzdb::RaftMessageResponse> reply_ptr(reply);
                                        std::unique_ptr<::grpc::ClientContext> context_ptr(context);

                                        if (!status.ok()) {
                                            // Synthesize a FAILED response so NuRaft can handle transport errors uniformly
                                            auto r = nuraft::cs_new<nuraft::resp_msg>(
                                                local_req->get_term(), get_resp_type(local_req->get_type()),
                                                local_req->get_dst(), local_req->get_src(), 0L, false);
                                            r->set_result_code(nuraft::cmd_result_code::FAILED);
                                            nuraft::ptr<nuraft::rpc_exception> no_ex;
                                            when_done(r, no_ex);
                                            return;
                                        }

                                        auto resp = BuildRespFromProto(*reply_ptr);
                                        if (!resp) {
                                            // Treat as FAILED response to avoid null callback path
                                            auto r = nuraft::cs_new<nuraft::resp_msg>(
                                                local_req->get_term(), get_resp_type(local_req->get_type()),
                                                local_req->get_dst(), local_req->get_src(), 0L, false);
                                            r->set_result_code(nuraft::cmd_result_code::FAILED);
                                            nuraft::ptr<nuraft::rpc_exception> no_ex;
                                            when_done(r, no_ex);
                                            return;
                                        }

                                        nuraft::ptr<nuraft::resp_msg> resp_ptr(resp.release());
                                        nuraft::ptr<nuraft::rpc_exception> no_ex;
                                        when_done(resp_ptr, no_ex);
                                    });
    }

    nuraft::ptr<nuraft::rpc_client> GrpcRpcClientFactory::create_client(const std::string& endpoint) {
        static std::atomic<uint64_t> next_id{1};
        auto cli = new GrpcRpcClient(endpoint, next_id.fetch_add(1));
        return nuraft::ptr<nuraft::rpc_client>(cli);
    }

    SimpleDelayedTaskScheduler::SimpleDelayedTaskScheduler() {
        worker_thread_ = std::thread(&SimpleDelayedTaskScheduler::worker, this);
    }

    SimpleDelayedTaskScheduler::~SimpleDelayedTaskScheduler() {
        stop_ = true;
        cv_.notify_all();
        if (worker_thread_.joinable()) {
            worker_thread_.join();
        }
    }

    void SimpleDelayedTaskScheduler::schedule(nuraft::ptr<nuraft::delayed_task>& task, int32_t milliseconds) {
        if (!task)
            return;
        auto expire_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds);
        {
            std::lock_guard<std::mutex> lk(mu_);
            tasks_.push({expire_at, task});
        }
        cv_.notify_one();
    }

    void SimpleDelayedTaskScheduler::cancel_impl(nuraft::ptr<nuraft::delayed_task>& task) {
        if (!task)
            return;
        task->cancel();
    }

    void SimpleDelayedTaskScheduler::worker() {
        SystemInfo::SetThreadName("raft-worker");
        while (!stop_) {
            std::unique_lock<std::mutex> lk(mu_);
            if (tasks_.empty()) {
                cv_.wait(lk, [this]() { return stop_ || !tasks_.empty(); });
            } else {
                auto now = std::chrono::steady_clock::now();
                auto next_expire = tasks_.top().expire_at;
                if (next_expire <= now) {
                    auto entry = tasks_.top();
                    tasks_.pop();
                    lk.unlock();
                    entry.task->execute();
                    continue;
                } else {
                    cv_.wait_until(lk, next_expire, [this]() { return stop_.load(); });
                }
            }
        }
    }
} // namespace watzdb::raft
