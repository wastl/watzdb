#include "grpc_transport.h"
#include "absl/log/log.h"
#include "services/common/system_info.h"
#include "raft.pb.h"
#include "services/common/interceptor/interceptor.h"
#include <libnuraft/resp_msg.hxx>
#include <libnuraft/raft_server_handler.hxx>
#include <libnuraft/snapshot_sync_req.hxx>
#include <chrono>

namespace watzdb::raft {
    namespace {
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

        RaftResultCode ToProtoResultCode(nuraft::cmd_result_code rc) {
            return static_cast<RaftResultCode>(static_cast<int32_t>(rc));
        }

        nuraft::cmd_result_code FromProtoResultCode(RaftResultCode rc) {
            return static_cast<nuraft::cmd_result_code>(static_cast<int32_t>(rc));
        }

        void FillRequestHeaderFromMsg(const nuraft::req_msg& msg, RaftRequestHeader* out) {
            out->set_term(msg.get_term());
            out->set_src(msg.get_src());
            out->set_dst(msg.get_dst());
            out->set_last_log_term(msg.get_last_log_term());
            out->set_last_log_idx(msg.get_last_log_idx());
            out->set_commit_idx(msg.get_commit_idx());
        }

        void FillResponseHeaderFromMsg(const nuraft::resp_msg& msg, RaftResponseHeader* out) {
            out->set_term(msg.get_term());
            out->set_src(msg.get_src());
            out->set_dst(msg.get_dst());
            out->set_next_idx(msg.get_next_idx());
            out->set_accepted(msg.get_accepted());
            out->set_result_code(ToProtoResultCode(msg.get_result_code()));
        }

        void FillProtoFromConfig(const nuraft::cluster_config& config, RaftClusterConfig* out) {
            out->set_log_idx(config.get_log_idx());
            out->set_prev_log_idx(config.get_prev_log_idx());
            out->set_async_replication(config.is_async_replication());
            out->set_user_ctx(config.get_user_ctx());
            for (const auto& srv : config.get_servers()) {
                auto* psrv = out->add_servers();
                psrv->set_id(srv->get_id());
                psrv->set_dc_id(srv->get_dc_id());
                psrv->set_endpoint(srv->get_endpoint());
                psrv->set_aux(srv->get_aux());
                psrv->set_learner(srv->is_learner());
                psrv->set_priority(srv->get_priority());
            }
        }

        nuraft::ptr<nuraft::cluster_config> BuildConfigFromProto(const RaftClusterConfig& in) {
            auto config = nuraft::cs_new<nuraft::cluster_config>(in.log_idx(), in.prev_log_idx(),
                                                                 in.async_replication());
            config->set_user_ctx(in.user_ctx());
            for (const auto& srv : in.servers()) {
                config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(
                    srv.id(), srv.dc_id(), srv.endpoint(), srv.aux(), srv.learner(), srv.priority()));
            }
            return config;
        }

        void FillProtoFromLogEntry(const nuraft::ptr<nuraft::log_entry>& entry, RaftLogEntry* out) {
            assert(entry && out);
            if (!entry || !out)
                return;
            out->set_term(entry->get_term());
            out->set_val_type(static_cast<uint32_t>(entry->get_val_type()));
            out->set_timestamp(entry->get_timestamp());

            const void* data = entry->get_buf().data_begin();
            size_t len = entry->get_buf().size();

            if (len > 0) {
                nuraft::buffer& buf = entry->get_buf();
                buf.pos(0);
                switch (entry->get_val_type()) {
                case nuraft::log_val_type::app_log:
                    {
                        RaftAppLogEntry app;
                        if (app.ParseFromArray(data, static_cast<int>(len))) {
                            *out->mutable_app_log() = app;
                        } else {
                            out->set_raw(data, len);
                        }
                    }
                    break;
                case nuraft::log_val_type::conf:
                    {
                        auto conf = nuraft::cluster_config::deserialize(buf);
                        FillProtoFromConfig(*conf, out->mutable_config());
                    }
                    break;
                case nuraft::log_val_type::cluster_server:
                    {
                        auto srv = nuraft::srv_config::deserialize(buf);
                        auto* psrv = out->mutable_server();
                        psrv->set_id(srv->get_id());
                        psrv->set_dc_id(srv->get_dc_id());
                        psrv->set_endpoint(srv->get_endpoint());
                        psrv->set_aux(srv->get_aux());
                        psrv->set_learner(srv->is_learner());
                        psrv->set_priority(srv->get_priority());
                    }
                    break;
                case nuraft::log_val_type::log_pack:
                    {
                        // Custom format from LogStore::pack
                        // [num_entries: int32][for each: index(ulong) term(ulong) type(int32) data_size(ulong) data(bytes)]
                        try {
                            nuraft::int32 num = buf.get_int();
                            auto* pack = out->mutable_log_pack();
                            for (int i = 0; i < num; ++i) {
                                auto* pe = pack->add_entries();
                                pe->set_index(buf.get_ulong());
                                pe->set_term(buf.get_ulong());
                                pe->set_val_type(buf.get_int());
                                ulong dsize = buf.get_ulong();
                                pe->set_data(buf.get_raw(dsize), dsize);
                            }
                        } catch (...) {
                            out->set_raw(data, len);
                        }
                    }
                    break;
                case nuraft::log_val_type::snp_sync_req:
                    {
                        auto snp_req = nuraft::snapshot_sync_req::deserialize(buf);
                        auto* psnp = out->mutable_snp_sync_req();
                        psnp->set_offset(snp_req->get_offset());
                        psnp->set_done(snp_req->is_done());
                        psnp->set_data(snp_req->get_data().data_begin(), snp_req->get_data().size());

                        auto& meta = snp_req->get_snapshot();
                        auto* pmeta = psnp->mutable_snapshot();
                        pmeta->set_last_log_idx(meta.get_last_log_idx());
                        pmeta->set_last_log_term(meta.get_last_log_term());
                        pmeta->set_size(meta.size());
                        pmeta->set_type(meta.get_type());
                        if (meta.get_last_config()) {
                            FillProtoFromConfig(*meta.get_last_config(), pmeta->mutable_last_config());
                        }
                    }
                    break;
                default:
                    out->set_raw(data, len);
                    break;
                }
            }
        }

        nuraft::ptr<nuraft::log_entry> BuildLogEntryFromProto(const RaftLogEntry& in) {
            nuraft::ptr<nuraft::buffer> data_buf;
            switch (in.payload_case()) {
            case RaftLogEntry::kAppLog:
                {
                    std::string bytes;
                    in.app_log().SerializeToString(&bytes);
                    data_buf = nuraft::buffer::alloc(bytes.size());
                    ::memcpy(data_buf->data_begin(), bytes.data(), bytes.size());
                }
                break;
            case RaftLogEntry::kConfig:
                {
                    auto conf = BuildConfigFromProto(in.config());
                    data_buf = conf->serialize();
                }
                break;
            case RaftLogEntry::kServer:
                {
                    nuraft::srv_config srv(in.server().id(), in.server().dc_id(), in.server().endpoint(),
                                           in.server().aux(), in.server().learner(), in.server().priority());
                    data_buf = srv.serialize();
                }
                break;
            case RaftLogEntry::kLogPack:
                {
                    // NuRaft's LogStore::pack format
                    size_t total = sizeof(nuraft::int32);
                    for (const auto& pe : in.log_pack().entries()) {
                        total += sizeof(nuraft::ulong) + sizeof(nuraft::ulong) + sizeof(nuraft::int32) + sizeof(
                            nuraft::ulong) + pe.data().size();
                    }
                    data_buf = nuraft::buffer::alloc(total);
                    data_buf->put(static_cast<nuraft::int32>(in.log_pack().entries_size()));
                    for (const auto& pe : in.log_pack().entries()) {
                        data_buf->put(static_cast<nuraft::ulong>(pe.index()));
                        data_buf->put(static_cast<nuraft::ulong>(pe.term()));
                        data_buf->put(static_cast<nuraft::int32>(pe.val_type()));
                        data_buf->put(static_cast<nuraft::ulong>(pe.data().size()));
                        data_buf->put_raw(reinterpret_cast<const nuraft::byte*>(pe.data().data()), pe.data().size());
                    }
                }
                break;
            case RaftLogEntry::kSnpSyncReq:
                {
                    auto& m = in.snp_sync_req().snapshot();
                    auto conf = BuildConfigFromProto(m.last_config());
                    auto meta = nuraft::cs_new<nuraft::snapshot>(m.last_log_idx(), m.last_log_term(), conf, m.size(),
                                                                 static_cast<nuraft::snapshot::type>(m.type()));

                    nuraft::ptr<nuraft::buffer> sbuf = nuraft::buffer::alloc(in.snp_sync_req().data().size());
                    ::memcpy(sbuf->data_begin(), in.snp_sync_req().data().data(), in.snp_sync_req().data().size());

                    nuraft::snapshot_sync_req req(meta, in.snp_sync_req().offset(), sbuf, in.snp_sync_req().done());
                    data_buf = req.serialize();
                }
                break;
            case RaftLogEntry::kCustom:
                data_buf = nuraft::buffer::alloc(in.custom().size());
                ::memcpy(data_buf->data_begin(), in.custom().data(), in.custom().size());
                break;
            case RaftLogEntry::kRaw:
                data_buf = nuraft::buffer::alloc(in.raw().size());
                ::memcpy(data_buf->data_begin(), in.raw().data(), in.raw().size());
                break;
            default:
                data_buf = nuraft::buffer::alloc(0);
                break;
            }
            data_buf->pos(0);
            return nuraft::cs_new<nuraft::log_entry>(
                in.term(), data_buf, static_cast<nuraft::log_val_type>(in.val_type()), in.timestamp());
        }

        void FillProtoFromReq(const nuraft::ptr<nuraft::req_msg>& req, RaftMessageRequest* out) {
            assert(req && out);
            if (!out || !req) return;
            out->Clear();
            out->set_type(static_cast<RaftMessageType>(req->get_type()));
            FillRequestHeaderFromMsg(*req, out->mutable_header());

            if (req->get_type() == nuraft::install_snapshot_request) {
                if (!req->log_entries().empty()) {
                    if (nuraft::ptr<nuraft::log_entry> entry = req->log_entries().at(0)) {
                        if (nuraft::ptr<nuraft::buffer> buf = entry->get_buf_ptr()) {
                            buf->pos(0);
                            try {
                                if (auto snp_req = nuraft::snapshot_sync_req::deserialize(*buf)) {
                                    auto* psnp = out->mutable_snp_sync_req();
                                    psnp->set_offset(snp_req->get_offset());
                                    psnp->set_done(snp_req->is_done());
                                    psnp->set_data(snp_req->get_data().data_begin(), snp_req->get_data().size());

                                    auto& meta = snp_req->get_snapshot();
                                    auto* pmeta = psnp->mutable_snapshot();
                                    pmeta->set_last_log_idx(meta.get_last_log_idx());
                                    pmeta->set_last_log_term(meta.get_last_log_term());
                                    pmeta->set_size(meta.size());
                                    pmeta->set_type(meta.get_type());
                                    if (meta.get_last_config()) {
                                        FillProtoFromConfig(*meta.get_last_config(), pmeta->mutable_last_config());
                                    }
                                }
                            } catch (...) {
                                LOG(ERROR) << "gRPC RAFT: Failed to deserialize snapshot_sync_req";
                            }
                        }
                    }
                }
            } else {
                for (auto& entry : req->log_entries()) {
                    FillProtoFromLogEntry(entry, out->add_entries());
                }
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromProto(const RaftMessageRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), static_cast<nuraft::msg_type>(in.type()), in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());

            if (in.type() == INSTALL_SNAPSHOT_REQUEST && in.has_snp_sync_req()) {
                auto& m = in.snp_sync_req().snapshot();
                auto conf = BuildConfigFromProto(m.last_config());
                auto dummy_snp = nuraft::cs_new<nuraft::snapshot>(
                    m.last_log_idx(), m.last_log_term(), conf, m.size(), static_cast<nuraft::snapshot::type>(m.type()));

                nuraft::ptr<nuraft::buffer> data_buf = nuraft::buffer::alloc(in.snp_sync_req().data().size());
                ::memcpy(data_buf->data_begin(), in.snp_sync_req().data().data(), in.snp_sync_req().data().size());

                auto snp_req = nuraft::cs_new<nuraft::snapshot_sync_req>(
                    dummy_snp, in.snp_sync_req().offset(), data_buf, in.snp_sync_req().done());

                auto serialized_snp = snp_req->serialize();
                auto le = nuraft::cs_new<nuraft::log_entry>(in.header().term(), serialized_snp, nuraft::snp_sync_req);
                req->log_entries().push_back(le);
            } else {
                for (const auto& e : in.entries()) {
                    req->log_entries().push_back(BuildLogEntryFromProto(e));
                }
            }
            return req;
        }

        void FillProtoFromResp(const nuraft::ptr<nuraft::resp_msg>& resp, RaftMessageResponse* out) {
            assert(resp && out);
            if (!out || !resp) return;
            out->Clear();
            out->set_type(static_cast<RaftMessageType>(resp->get_type()));
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
            out->set_next_batch_size_hint_in_bytes(resp->get_next_batch_size_hint_in_bytes());
        }

        std::unique_ptr<nuraft::resp_msg> BuildRespFromProto(const RaftMessageResponse& in) {
            auto resp = std::make_unique<nuraft::resp_msg>(
                in.header().term(), static_cast<nuraft::msg_type>(in.type()), in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            resp->set_next_batch_size_hint_in_bytes(in.next_batch_size_hint_in_bytes());
            return resp;
        }

        template <typename ProtoMsg>
        void FillRequest(const nuraft::ptr<nuraft::req_msg>& req, ProtoMsg* out) {
            assert(req && out);
            if (!req || !out) return;
            FillRequestHeaderFromMsg(*req, out->mutable_header());
        }

        template <typename ProtoMsg>
        void FillRequestWithEntries(const nuraft::ptr<nuraft::req_msg>& req, ProtoMsg* out) {
            assert(req && out);
            if (!req || !out) return;
            FillRequest(req, out);
            for (auto& entry : req->log_entries()) {
                if (entry) FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        template <typename ProtoMsg>
        void FillResponse(const nuraft::ptr<nuraft::resp_msg>& resp, ProtoMsg* out) {
            assert(resp && out);
            if (!resp || !out) return;
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        template <typename ProtoMsg>
        nuraft::ptr<nuraft::req_msg> BuildReqHeader(const ProtoMsg& in, nuraft::msg_type type) {
            return nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), type, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
        }

        template <typename ProtoMsg>
        nuraft::ptr<nuraft::req_msg> BuildReqWithEntries(const ProtoMsg& in, nuraft::msg_type type) {
            auto req = BuildReqHeader(in, type);
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        template <typename ProtoMsg>
        nuraft::ptr<nuraft::resp_msg> BuildRespHeader(const ProtoMsg& in, nuraft::msg_type type) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), type, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }


        // InstallSnapshot specialized conversion
        void FillInstallSnapshotRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftInstallSnapshotRequest* out) {
            assert(req && out);
            if (!req || !out) return;
            FillRequestHeaderFromMsg(*req, out->mutable_header());

            if (!req->log_entries().empty()) {
                nuraft::ptr<nuraft::log_entry> entry = req->log_entries().at(0);
                if (entry) {
                    nuraft::ptr<nuraft::buffer> buf = entry->get_buf_ptr();
                    if (buf) {
                        buf->pos(0);
                        try {
                            auto snp_req = nuraft::snapshot_sync_req::deserialize(*buf);
                            if (snp_req) {
                                auto* psnp = out->mutable_snp_sync_req();
                                psnp->set_offset(snp_req->get_offset());
                                psnp->set_done(snp_req->is_done());
                                psnp->set_data(snp_req->get_data().data_begin(), snp_req->get_data().size());

                                auto& meta = snp_req->get_snapshot();
                                auto* pmeta = psnp->mutable_snapshot();
                                pmeta->set_last_log_idx(meta.get_last_log_idx());
                                pmeta->set_last_log_term(meta.get_last_log_term());
                                pmeta->set_size(meta.size());
                                pmeta->set_type(meta.get_type());
                                if (meta.get_last_config()) {
                                    FillProtoFromConfig(*meta.get_last_config(), pmeta->mutable_last_config());
                                }
                            }
                        } catch (...) {
                            LOG(ERROR) << "gRPC RAFT: Failed to deserialize snapshot_sync_req";
                        }
                    }
                }
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromInstallSnapshot(const RaftInstallSnapshotRequest& in) {
            auto req = BuildReqHeader(in, nuraft::install_snapshot_request);

            if (in.has_snp_sync_req()) {
                auto& m = in.snp_sync_req().snapshot();
                auto conf = BuildConfigFromProto(m.last_config());
                auto snp_obj = nuraft::cs_new<nuraft::snapshot>(
                    m.last_log_idx(), m.last_log_term(), conf, m.size(), static_cast<nuraft::snapshot::type>(m.type()));

                nuraft::ptr<nuraft::buffer> data_buf = nuraft::buffer::alloc(in.snp_sync_req().data().size());
                ::memcpy(data_buf->data_begin(), in.snp_sync_req().data().data(), in.snp_sync_req().data().size());

                auto snp_req = nuraft::cs_new<nuraft::snapshot_sync_req>(
                    snp_obj, in.snp_sync_req().offset(), data_buf, in.snp_sync_req().done());

                auto serialized_snp = snp_req->serialize();
                auto le = nuraft::cs_new<nuraft::log_entry>(in.header().term(), serialized_snp, nuraft::snp_sync_req);
                req->log_entries().push_back(le);
            }
            return req;
        }

    }

    GrpcRpcListener::GrpcRpcListener(int port)
        : service_(this), port_(port) {
    }

    GrpcRpcListener::~GrpcRpcListener() {
        GrpcRpcListener::shutdown();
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

        grpc::ServerBuilder builder;
        builder.AddListeningPort(address, ::grpc::InsecureServerCredentials());
        {
            std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> creators;
            creators.push_back(std::make_unique<TracingInterceptorFactory>());
            builder.experimental().SetInterceptorCreators(std::move(creators));
        }
        builder.SetMaxReceiveMessageSize(1024 * 1024 * 100);
        builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, 20000);
        builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
        builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, 5000);
        builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
        builder.RegisterService(&service_);
        server_ = builder.BuildAndStart();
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
                                                                          const RaftMessageRequest* request,
                                                                          RaftMessageResponse* response) {
        LOG(WARNING) << "SendMessage called; use a typed method instead. RequestContext: " << request->DebugString();

        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            nuraft::ptr<nuraft::resp_msg> resp = nuraft::cs_new<nuraft::resp_msg>(
                0, nuraft::append_entries_response, -1, -1, 0L, false);
            resp->set_result_code(nuraft::cmd_result_code::FAILED);
            FillProtoFromResp(resp, response);
            reactor->Finish(::grpc::Status::OK);
            return reactor;
        }
        auto req = BuildReqFromProto(*request);
        nuraft::raft_server* srv = outer_->handler_.get();
        auto resp_res = process_req(srv, *req);
        if (!resp_res) {
            resp_res = nuraft::cs_new<nuraft::resp_msg>(req->get_term(), get_resp_type(req->get_type()), req->get_dst(),
                                                        req->get_src(), 0L, false);
            resp_res->set_result_code(nuraft::cmd_result_code::FAILED);
        }
        FillProtoFromResp(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::AppendEntries(::grpc::CallbackServerContext* context,
                                                const RaftAppendEntriesRequest* request,
                                                RaftAppendEntriesResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftAppendEntriesRequest& in) { return BuildReqWithEntries(in, nuraft::append_entries_request); },
                           [](const nuraft::ptr<nuraft::resp_msg>& resp, RaftAppendEntriesResponse* out) {
                               FillResponse(resp, out);
                               out->set_next_batch_size_hint_in_bytes(resp->get_next_batch_size_hint_in_bytes());
                           });
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::RequestVote(::grpc::CallbackServerContext* context,
                                                                          const RaftRequestVoteRequest* request,
                                                                          RaftRequestVoteResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftRequestVoteRequest& in) { return BuildReqHeader(in, nuraft::request_vote_request); },
                           FillResponse<RaftRequestVoteResponse>);
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::InstallSnapshot(::grpc::CallbackServerContext* context,
                                                  const RaftInstallSnapshotRequest* request,
                                                  RaftInstallSnapshotResponse* response) {
        return process_rpc(context, request, response, BuildReqFromInstallSnapshot, FillResponse<RaftInstallSnapshotResponse>);
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::AddServer(::grpc::CallbackServerContext* context,
                                            const RaftAddServerRequest* request,
                                            RaftAddServerResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftAddServerRequest& in) { return BuildReqWithEntries(in, nuraft::add_server_request); },
                           FillResponse<RaftAddServerResponse>);
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::RemoveServer(::grpc::CallbackServerContext* context,
                                               const RaftRemoveServerRequest* request,
                                               RaftRemoveServerResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftRemoveServerRequest& in) { return BuildReqWithEntries(in, nuraft::remove_server_request); },
                           FillResponse<RaftRemoveServerResponse>);
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::SyncLog(::grpc::CallbackServerContext* context,
                                                                      const RaftSyncLogRequest* request,
                                                                      RaftSyncLogResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftSyncLogRequest& in) { return BuildReqWithEntries(in, nuraft::sync_log_request); },
                           FillResponse<RaftSyncLogResponse>);
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::JoinCluster(::grpc::CallbackServerContext* context,
                                              const RaftJoinClusterInternalRequest* request,
                                              RaftJoinClusterInternalResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftJoinClusterInternalRequest& in) { return BuildReqWithEntries(in, nuraft::join_cluster_request); },
                           FillResponse<RaftJoinClusterInternalResponse>);
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::LeaveCluster(::grpc::CallbackServerContext* context,
                                               const RaftLeaveClusterInternalRequest* request,
                                               RaftLeaveClusterInternalResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftLeaveClusterInternalRequest& in) { return BuildReqWithEntries(in, nuraft::leave_cluster_request); },
                           FillResponse<RaftLeaveClusterInternalResponse>);
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::Ping(::grpc::CallbackServerContext* context,
                                                                   const RaftPingRequest* request,
                                                                   RaftPingResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftPingRequest& in) { return BuildReqHeader(in, nuraft::ping_request); },
                           FillResponse<RaftPingResponse>);
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::PreVote(::grpc::CallbackServerContext* context,
                                                                      const RaftPreVoteRequest* request,
                                                                      RaftPreVoteResponse* response) {
        return process_rpc(context, request, response,
                           [](const RaftPreVoteRequest& in) { return BuildReqHeader(in, nuraft::pre_vote_request); },
                           FillResponse<RaftPreVoteResponse>);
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
        stub_ = RaftTransport::NewStub(channel_);
    }

    void GrpcRpcClient::send(nuraft::ptr<nuraft::req_msg>& req,
                             nuraft::rpc_handler& when_done,
                             uint64_t send_timeout_ms) {
        if (!channel_ || channel_->GetState(false) == GRPC_CHANNEL_SHUTDOWN) {
            nuraft::ptr<nuraft::resp_msg> r = nuraft::cs_new<nuraft::resp_msg>(
                req->get_term(), get_resp_type(req->get_type()), req->get_dst(), req->get_src(), 0L, false);
            r->set_result_code(nuraft::cmd_result_code::CANCELLED);
            nuraft::ptr<nuraft::rpc_exception> no_ex;
            when_done(r, no_ex);
            return;
        }

        auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(
            send_timeout_ms ? send_timeout_ms : 30000);

        auto call_rpc = [&](auto* request, auto* reply, auto rpc_method, auto build_resp_func,
                            nuraft::msg_type resp_type) {
            auto* context = new ::grpc::ClientContext();
            context->set_deadline(deadline);
            rpc_method(context, request, reply,
                       [request, reply, context, when_done, req, build_resp_func, resp_type](::grpc::Status status) {
                           std::unique_ptr<std::remove_pointer_t<decltype(request)>> req_p(request);
                           std::unique_ptr<std::remove_pointer_t<decltype(reply)>> reply_p(reply);
                           std::unique_ptr<::grpc::ClientContext> context_p(context);
                           nuraft::ptr<nuraft::resp_msg> r;
                           nuraft::ptr<nuraft::rpc_exception> no_ex;
                           if (!status.ok()) {
                               r = nuraft::cs_new<nuraft::resp_msg>(
                                   req->get_term(), get_resp_type(req->get_type()), req->get_dst(), req->get_src(), 0L, false);
                               r->set_result_code(nuraft::cmd_result_code::FAILED);
                           } else {
                               r = build_resp_func(*reply_p);
                           }
                           when_done(r, no_ex);
                       });
        };

        switch (req->get_type()) {
        case nuraft::append_entries_request:
            {
                auto* request = new RaftAppendEntriesRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftAppendEntriesResponse(),
                         [this](auto... args) { stub_->async()->AppendEntries(args...); },
                         [](const RaftAppendEntriesResponse& reply) {
                             auto resp = BuildRespHeader(reply, nuraft::append_entries_response);
                             resp->set_next_batch_size_hint_in_bytes(reply.next_batch_size_hint_in_bytes());
                             return resp;
                         }, nuraft::append_entries_response);
                break;
            }
        case nuraft::request_vote_request:
            {
                auto* request = new RaftRequestVoteRequest();
                FillRequest(req, request);
                call_rpc(request, new RaftRequestVoteResponse(),
                         [this](auto... args) { stub_->async()->RequestVote(args...); },
                         [](const RaftRequestVoteResponse& reply) { return BuildRespHeader(reply, nuraft::request_vote_response); },
                         nuraft::request_vote_response);
                break;
            }
        case nuraft::install_snapshot_request:
            {
                auto* request = new RaftInstallSnapshotRequest();
                FillInstallSnapshotRequest(req, request);
                call_rpc(request, new RaftInstallSnapshotResponse(),
                         [this](auto... args) { stub_->async()->InstallSnapshot(args...); },
                         [](const RaftInstallSnapshotResponse& reply) { return BuildRespHeader(reply, nuraft::install_snapshot_response); },
                         nuraft::install_snapshot_response);
                break;
            }
        case nuraft::add_server_request:
            {
                auto* request = new RaftAddServerRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftAddServerResponse(),
                         [this](auto... args) { stub_->async()->AddServer(args...); },
                         [](const RaftAddServerResponse& reply) { return BuildRespHeader(reply, nuraft::add_server_response); },
                         nuraft::add_server_response);
                break;
            }
        case nuraft::remove_server_request:
            {
                auto* request = new RaftRemoveServerRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftRemoveServerResponse(),
                         [this](auto... args) { stub_->async()->RemoveServer(args...); },
                         [](const RaftRemoveServerResponse& reply) { return BuildRespHeader(reply, nuraft::remove_server_response); },
                         nuraft::remove_server_response);
                break;
            }
        case nuraft::sync_log_request:
            {
                auto* request = new RaftSyncLogRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftSyncLogResponse(),
                         [this](auto... args) { stub_->async()->SyncLog(args...); },
                         [](const RaftSyncLogResponse& reply) { return BuildRespHeader(reply, nuraft::sync_log_request); },
                         nuraft::sync_log_response);
                break;
            }
        case nuraft::join_cluster_request:
            {
                auto* request = new RaftJoinClusterInternalRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftJoinClusterInternalResponse(),
                         [this](auto... args) { stub_->async()->JoinCluster(args...); },
                         [](const RaftJoinClusterInternalResponse& reply) { return BuildRespHeader(reply, nuraft::join_cluster_response); },
                         nuraft::join_cluster_response);
                break;
            }
        case nuraft::leave_cluster_request:
            {
                auto* request = new RaftLeaveClusterInternalRequest();
                FillRequestWithEntries(req, request);
                call_rpc(request, new RaftLeaveClusterInternalResponse(),
                         [this](auto... args) { stub_->async()->LeaveCluster(args...); },
                         [](const RaftLeaveClusterInternalResponse& reply) { return BuildRespHeader(reply, nuraft::leave_cluster_response); },
                         nuraft::leave_cluster_response);
                break;
            }
        case nuraft::ping_request:
            {
                auto* request = new RaftPingRequest();
                FillRequest(req, request);
                call_rpc(request, new RaftPingResponse(),
                         [this](auto... args) { stub_->async()->Ping(args...); },
                         [](const RaftPingResponse& reply) { return BuildRespHeader(reply, nuraft::ping_response); },
                         nuraft::ping_response);
                break;
            }
        case nuraft::pre_vote_request:
            {
                auto* request = new RaftPreVoteRequest();
                FillRequest(req, request);
                call_rpc(request, new RaftPreVoteResponse(),
                         [this](auto... args) { stub_->async()->PreVote(args...); },
                         [](const RaftPreVoteResponse& reply) { return BuildRespHeader(reply, nuraft::pre_vote_response); },
                         nuraft::pre_vote_response);
                break;
            }
        default:
            {
                LOG(WARNING) << "Unknown request type: " << req->get_type();
                auto* request = new RaftMessageRequest();
                FillProtoFromReq(req, request);
                auto* reply = new RaftMessageResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->SendMessage(context, request, reply,
                                            [request, reply, context, when_done, req](::grpc::Status status) {
                                                std::unique_ptr<RaftMessageRequest> req_p(request);
                                                std::unique_ptr<RaftMessageResponse> reply_p(reply);
                                                std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                nuraft::ptr<nuraft::resp_msg> r;
                                                nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                if (!status.ok()) {
                                                    r = nuraft::cs_new<nuraft::resp_msg>(
                                                        req->get_term(), get_resp_type(req->get_type()), req->get_dst(),
                                                        req->get_src(), 0L, false);
                                                    r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                } else {
                                                    r = nuraft::ptr<nuraft::resp_msg>(
                                                        BuildRespFromProto(*reply_p).release());
                                                }
                                                when_done(r, no_ex);
                                            });
                break;
            }
        }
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
        assert(task);
        if (!task) return;
        auto expire_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds);
        {
            std::lock_guard<std::mutex> lk(mu_);
            tasks_.push({expire_at, task});
        }
        cv_.notify_one();
    }

    void SimpleDelayedTaskScheduler::cancel_impl(nuraft::ptr<nuraft::delayed_task>& task) {
        assert(task);
        if (!task) return;
        task->cancel();
    }

    void SimpleDelayedTaskScheduler::worker() {
        SystemInfo::SetThreadName("raft-worker");
        while (!stop_) {
            std::unique_lock lk(mu_);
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
