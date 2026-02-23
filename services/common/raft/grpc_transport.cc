#include "grpc_transport.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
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
constexpr size_t RPC_REQ_HEADER_SIZE = (4*3 + 8*5 + 1*2);
constexpr size_t RPC_RESP_HEADER_SIZE = (4*3 + 8*3 + 1*3);
constexpr size_t CRC_FLAGS_LEN = 8;
constexpr uint32_t INCLUDE_META = 0x1;
constexpr uint32_t INCLUDE_HINT = 0x2; // resp only
constexpr uint32_t INCLUDE_LOG_TIMESTAMP = 0x4;
constexpr uint32_t CRC_ON_ENTIRE_MESSAGE = 0x8;
constexpr uint32_t CRC_ON_PAYLOAD = 0x10;
constexpr uint32_t INCLUDE_RESULT_CODE = 0x20; // resp only

// Simple CRC32 implementation to match NuRaft's if it's not exposed
uint32_t crc32_8(const void* data, size_t length, uint32_t previous_crc32) {
    const uint8_t* p = (const uint8_t*)data;
    uint32_t crc = ~previous_crc32;
    while (length--) {
        crc ^= *p++;
        for (int i = 0; i < 8; i++)
            crc = (crc >> 1) ^ (0xEDB88320 & (-(crc & 1)));
    }
    return ~crc;
}
}

nuraft::ptr<nuraft::buffer> SerializeReq(const nuraft::ptr<nuraft::req_msg>& req) {
    uint32_t flags = 0x0;
    for (auto& entry : req->log_entries()) {
        if (entry->get_timestamp() != 0) {
            flags |= INCLUDE_LOG_TIMESTAMP;
        }
        if (entry->has_crc32()) {
            flags |= CRC_ON_PAYLOAD;
        }
    }

    size_t LOG_ENTRY_FIXED_SIZE = 8 + 1 + 4; // term + val_type + data_len
    if (flags & INCLUDE_LOG_TIMESTAMP) LOG_ENTRY_FIXED_SIZE += 8;
    if (flags & CRC_ON_PAYLOAD) LOG_ENTRY_FIXED_SIZE += 5;

    int32_t log_data_size = 0;
    std::vector<nuraft::ptr<nuraft::buffer>> entry_bufs;
    entry_bufs.reserve(req->log_entries().size());
    for (auto& entry : req->log_entries()) {
        auto ebuf = nuraft::buffer::alloc(LOG_ENTRY_FIXED_SIZE + entry->get_buf().size());
        nuraft::buffer_serializer ss(ebuf);
        ss.put_u64(entry->get_term());
        ss.put_u8(entry->get_val_type());
        if (flags & INCLUDE_LOG_TIMESTAMP) {
            ss.put_u64(entry->get_timestamp());
        }
        if (flags & CRC_ON_PAYLOAD) {
            ss.put_u8(entry->has_crc32() ? 1 : 0);
            ss.put_u32(entry->get_crc32());
        }
        ss.put_i32((int32_t)entry->get_buf().size());
        ss.put_raw(entry->get_buf().data_begin(), entry->get_buf().size());
        entry_bufs.push_back(ebuf);
        log_data_size += (int32_t)ebuf->size();
    }

    auto out = nuraft::buffer::alloc(RPC_REQ_HEADER_SIZE + log_data_size);
    nuraft::buffer_serializer bs(out);
    bs.put_u8(0x0); // request marker
    bs.put_u8((uint8_t)req->get_type());
    bs.put_i32(req->get_src());
    bs.put_i32(req->get_dst());
    bs.put_u64(req->get_term());
    bs.put_u64(req->get_last_log_term());
    bs.put_u64(req->get_last_log_idx());
    bs.put_u64(req->get_commit_idx());
    bs.put_i32(log_data_size);

    // header CRC (over header without flags+crc field)
    uint32_t crc_header = crc32_8(out->data_begin(), RPC_REQ_HEADER_SIZE - CRC_FLAGS_LEN, 0);
    uint64_t flags_crc = ((uint64_t)flags << 32) | crc_header;
    bs.put_u64(flags_crc);

    if (log_data_size > 0) {
        for (auto& ebuf : entry_bufs) {
            ebuf->pos(0);
            bs.put_buffer(*ebuf);
        }
    }
    out->pos(0);
    return out;
}

std::unique_ptr<nuraft::req_msg> DeserializeReq(const void* data, size_t size) {
    auto buf = nuraft::buffer::alloc(size);
    ::memcpy(buf->data_begin(), data, size);
    buf->pos(0);

    nuraft::buffer_serializer bs(buf);
    uint8_t marker = bs.get_u8();
    if (marker != 0x0) return nullptr;
    auto t = (nuraft::msg_type)bs.get_u8();
    int32_t src = bs.get_i32();
    int32_t dst = bs.get_i32();
    uint64_t term = bs.get_u64();
    uint64_t last_term = bs.get_u64();
    uint64_t last_idx = bs.get_u64();
    uint64_t commit_idx = bs.get_u64();
    int32_t log_data_size = bs.get_i32();
    uint64_t flags_crc = bs.get_u64();
    uint32_t flags = (uint32_t)(flags_crc >> 32);

    auto req = std::make_unique<nuraft::req_msg>(term, t, src, dst, last_term, last_idx, commit_idx);

    if (log_data_size > 0) {
        size_t end_pos = bs.pos() + (size_t)log_data_size;
        while (bs.pos() < end_pos) {
            uint64_t le_term = bs.get_u64();
            uint8_t val_type = bs.get_u8();
            uint64_t le_timestamp = 0;
            if (flags & INCLUDE_LOG_TIMESTAMP) {
                le_timestamp = bs.get_u64();
            }
            if (flags & CRC_ON_PAYLOAD) {
                bs.get_u8(); // has_crc
                bs.get_u32(); // crc32
            }
            int32_t data_len = bs.get_i32();
            auto data_buf = nuraft::buffer::alloc(data_len);
            bs.get_buffer(data_buf);
            data_buf->pos(0);
            auto le = nuraft::cs_new<nuraft::log_entry>(le_term, data_buf, (nuraft::log_val_type)val_type, le_timestamp);
            req->log_entries().push_back(le);
        }
    }
    return req;
}

nuraft::ptr<nuraft::buffer> SerializeResp(const nuraft::ptr<nuraft::resp_msg>& resp) {
    uint32_t flags = 0x0;
    if (resp->get_next_batch_size_hint_in_bytes()) flags |= INCLUDE_HINT;

    // Determine if we need to include result code (for client/srv changes)
    bool include_result_code = (resp->get_type() == nuraft::msg_type::client_request ||
                                resp->get_type() == nuraft::msg_type::add_server_request ||
                                resp->get_type() == nuraft::msg_type::remove_server_request);
    if (include_result_code) flags |= INCLUDE_RESULT_CODE;

    // Support for META is not fully implemented in terms of where the string comes from,
    // but we should check if flags indicate it. NuRaft responses usually don't have meta
    // unless specifically configured.

    size_t resp_hint_size = (flags & INCLUDE_HINT) ? (2*2 + 8) : 0;
    size_t result_code_size = (flags & INCLUDE_RESULT_CODE) ? 4 : 0;

    int32_t resp_ctx_size = 0;
    auto ctx = resp->get_ctx();
    if (ctx) resp_ctx_size = (int32_t)ctx->size();

    int32_t carried_data_size = (int32_t)(resp_hint_size + result_code_size + resp_ctx_size);

    auto out = nuraft::buffer::alloc(RPC_RESP_HEADER_SIZE + carried_data_size);
    nuraft::buffer_serializer bs(out);
    bs.put_u8(0x1); // response marker
    bs.put_u8((uint8_t)resp->get_type());
    bs.put_i32(resp->get_src());
    bs.put_i32(resp->get_dst());
    bs.put_u64(resp->get_term());
    bs.put_u64(resp->get_next_idx());
    bs.put_u8(resp->get_accepted() ? 1 : 0);
    bs.put_i32(carried_data_size);

    uint32_t crc_header = crc32_8(out->data_begin(), RPC_RESP_HEADER_SIZE - CRC_FLAGS_LEN, 0);
    uint64_t flags_crc = ((uint64_t)flags << 32) | crc_header;
    bs.put_u64(flags_crc);

    if (flags & INCLUDE_HINT) {
        bs.put_u16(0); // version
        bs.put_u16(8); // length
        bs.put_i64(resp->get_next_batch_size_hint_in_bytes());
    }

    if (resp_ctx_size > 0) {
        ctx->pos(0);
        bs.put_buffer(*ctx);
    }

    if (flags & INCLUDE_RESULT_CODE) {
        bs.put_i32((int32_t)resp->get_result_code());
    }

    out->pos(0);
    return out;
}

std::unique_ptr<nuraft::resp_msg> DeserializeResp(const void* data, size_t size) {
    auto buf = nuraft::buffer::alloc(size);
    ::memcpy(buf->data_begin(), data, size);
    buf->pos(0);
    nuraft::buffer_serializer bs(buf);
    uint8_t marker = bs.get_u8();
    if (marker != 0x1) return nullptr;
    auto t = (nuraft::msg_type)bs.get_u8();
    int32_t src = bs.get_i32();
    int32_t dst = bs.get_i32();
    uint64_t term = bs.get_u64();
    uint64_t next_idx = bs.get_u64();
    uint8_t accepted = bs.get_u8();
    int32_t carried_data_size = bs.get_i32();
    uint64_t flags_crc = bs.get_u64();
    uint32_t flags = (uint32_t)(flags_crc >> 32);

    auto resp = std::make_unique<nuraft::resp_msg>(term, t, src, dst, next_idx, accepted != 0);

    if (flags & INCLUDE_HINT) {
        bs.get_u16(); // version
        bs.get_u16(); // length
        resp->set_next_batch_size_hint_in_bytes(bs.get_i64());
    }

    // carried_data_size = hint_size + result_code_size + ctx_size
    size_t result_code_size = (flags & INCLUDE_RESULT_CODE) ? 4 : 0;
    size_t hint_size = (flags & INCLUDE_HINT) ? (4 + 8) : 0;
    int32_t ctx_size = carried_data_size - (int32_t)(hint_size + result_code_size);

    if (ctx_size > 0) {
        auto ctx_buf = nuraft::buffer::alloc(ctx_size);
        bs.get_buffer(ctx_buf);
        ctx_buf->pos(0);
        resp->set_ctx(ctx_buf);
    }

    if (flags & INCLUDE_RESULT_CODE) {
        resp->set_result_code((nuraft::cmd_result_code)bs.get_i32());
    }

    return resp;
}

GrpcRpcListener::GrpcRpcListener(int port)
    : service_(this), port_(port) {
}

GrpcRpcListener::~GrpcRpcListener() {
    shutdown();
}

void GrpcRpcListener::listen(nuraft::ptr<nuraft::msg_handler>& handler) {
    std::lock_guard<std::mutex> lk(mu_);
    handler_ = handler;
    if (running_) return;

    std::string address = std::string("0.0.0.0:") + std::to_string(port_);
    builder_.AddListeningPort(address, ::grpc::InsecureServerCredentials());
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
    std::lock_guard<std::mutex> lk(mu_);
    if (server_) {
        server_->Shutdown(std::chrono::system_clock::now());
        server_.reset();
        running_ = false;
    }
}

void GrpcRpcListener::shutdown() {
    stop();
}

::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::SendMessage(::grpc::CallbackServerContext* context,
                                                                          const ::watzdb::RaftMessageRequest* request,
                                                                          ::watzdb::RaftMessageResponse* response) {
    auto* reactor = context->DefaultReactor();
    if (!outer_->handler_) {
        LOG(ERROR) << "gRPC RAFT: No handler registered";
        // Return a FAILED response to let peer handle it gracefully
        nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(0, nuraft::msg_type::append_entries_response, -1, -1, 0L, false);
        resp->set_result_code(nuraft::cmd_result_code::FAILED);
        auto buf = SerializeResp(resp);
        response->set_payload(buf->data_begin(), buf->size());
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    auto req = DeserializeReq(request->payload().data(), request->payload().size());
    if (!req) {
        LOG(ERROR) << "gRPC RAFT: Failed to deserialize request";
        // Respond with FAILED so that sender can retry/backoff instead of transport error
        nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(0, nuraft::msg_type::append_entries_response, -1, -1, 0L, false);
        resp->set_result_code(nuraft::cmd_result_code::BAD_REQUEST);
        auto buf = SerializeResp(resp);
        response->set_payload(buf->data_begin(), buf->size());
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    nuraft::ptr<nuraft::req_msg> req_ptr(req.release());
    nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
    if (!srv) {
        LOG(ERROR) << "gRPC RAFT: Handler is not a raft_server instance";
        // Return FAILED so peer treats it as RAFT-level failure
        nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(req_ptr->get_term(), req_ptr->get_type(), req_ptr->get_dst(), req_ptr->get_src(), 0L, false);
        resp->set_result_code(nuraft::cmd_result_code::FAILED);
        auto buf = SerializeResp(resp);
        response->set_payload(buf->data_begin(), buf->size());
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    auto resp_res = process_req(srv, *req_ptr);
    if (!resp_res) {
        // Create a generic FAILED response preserving src/dst to avoid null-response path in NuRaft
        nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(req_ptr->get_term(), req_ptr->get_type(), req_ptr->get_dst(), req_ptr->get_src(), 0L, false);
        resp->set_result_code(nuraft::cmd_result_code::FAILED);
        auto buf = SerializeResp(resp);
        response->set_payload(buf->data_begin(), buf->size());
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    auto buf = SerializeResp(resp_res);
    response->set_payload(buf->data_begin(), buf->size());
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
      channel_ = ::grpc::CreateCustomChannel(endpoint, ::grpc::InsecureChannelCredentials(), args);
      stub_ = ::watzdb::RaftTransport::NewStub(channel_);
}

void GrpcRpcClient::send(nuraft::ptr<nuraft::req_msg>& req,
                         nuraft::rpc_handler& when_done,
                         uint64_t send_timeout_ms) {
    auto buf = SerializeReq(req);
    auto* request = new ::watzdb::RaftMessageRequest();
    request->set_payload(buf->data_begin(), buf->size());

    auto* reply = new ::watzdb::RaftMessageResponse();
    auto* context = new ::grpc::ClientContext();
    if (send_timeout_ms) {
        auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(send_timeout_ms);
        context->set_deadline(deadline);
    }

    // Capture the request to use in when_done if needed (e.g. for exception)
    auto local_req = req;

    stub_->async()->SendMessage(context, request, reply, [request, reply, context, when_done, local_req](::grpc::Status status) {
        std::unique_ptr<::watzdb::RaftMessageRequest> req_ptr(request);
        std::unique_ptr<::watzdb::RaftMessageResponse> reply_ptr(reply);
        std::unique_ptr<::grpc::ClientContext> context_ptr(context);

        if (!status.ok()) {
            // Synthesize a FAILED response so NuRaft can handle transport errors uniformly
            auto r = nuraft::cs_new<nuraft::resp_msg>(local_req->get_term(), local_req->get_type(), local_req->get_dst(), local_req->get_src(), 0L, false);
            r->set_result_code(nuraft::cmd_result_code::FAILED);
            nuraft::ptr<nuraft::rpc_exception> no_ex;
            when_done(r, no_ex);
            return;
        }

        auto resp = DeserializeResp(reply_ptr->payload().data(), reply_ptr->payload().size());
        if (!resp) {
            // Treat as FAILED response to avoid null callback path
            auto r = nuraft::cs_new<nuraft::resp_msg>(local_req->get_term(), local_req->get_type(), local_req->get_dst(), local_req->get_src(), 0L, false);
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
    if (!task) return;
    auto expire_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds);
    {
        std::lock_guard<std::mutex> lk(mu_);
        tasks_.push({expire_at, task});
    }
    cv_.notify_one();
}

void SimpleDelayedTaskScheduler::cancel_impl(nuraft::ptr<nuraft::delayed_task>& task) {
    if (!task) return;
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
