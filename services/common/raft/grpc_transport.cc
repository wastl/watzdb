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
    // Apache 2.0 Notice: The following serialization logic is derived from
    // NuRaft's ASIO transport implementation (`asio_service.cxx`) to ensure
    // wire compatibility, with minimal subset implemented here.
    // See: https://github.com/eBay/NuRaft (Apache-2.0 License)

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
            if (!entry)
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
            if (!out)
                return;
            out->Clear();
            out->set_type(static_cast<RaftMessageType>(req->get_type()));
            FillRequestHeaderFromMsg(*req, out->mutable_header());

            if (req->get_type() == nuraft::install_snapshot_request) {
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
            if (!out)
                return;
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

        // New specialized conversion helpers

        void FillAppendEntriesRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftAppendEntriesRequest* out) {
            if (!req)
                return;
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                if (entry)
                    FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromAppendEntries(const RaftAppendEntriesRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::append_entries_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillAppendEntriesResponse(const nuraft::ptr<nuraft::resp_msg>& resp, RaftAppendEntriesResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
            out->set_next_batch_size_hint_in_bytes(resp->get_next_batch_size_hint_in_bytes());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromAppendEntries(const RaftAppendEntriesResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::append_entries_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            resp->set_next_batch_size_hint_in_bytes(in.next_batch_size_hint_in_bytes());
            return resp;
        }

        // InstallSnapshot specialized conversion
        void FillInstallSnapshotRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftInstallSnapshotRequest* out) {
            if (!req)
                return;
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

        nuraft::ptr<nuraft::req_msg> BuildReqFromInstallSnapshot(const ::watzdb::RaftInstallSnapshotRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::install_snapshot_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());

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

        void FillInstallSnapshotResponse(const nuraft::ptr<nuraft::resp_msg>& resp,
                                         ::watzdb::RaftInstallSnapshotResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromInstallSnapshot(const ::watzdb::RaftInstallSnapshotResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::install_snapshot_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // RequestVote specialized conversion
        void FillRequestVoteRequest(const nuraft::ptr<nuraft::req_msg>& req, ::watzdb::RaftRequestVoteRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromRequestVote(const ::watzdb::RaftRequestVoteRequest& in) {
            return nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::request_vote_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
        }

        void FillRequestVoteResponse(const nuraft::ptr<nuraft::resp_msg>& resp,
                                     ::watzdb::RaftRequestVoteResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromRequestVote(const ::watzdb::RaftRequestVoteResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::request_vote_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // AddServer specialized conversion
        void FillAddServerRequest(const nuraft::ptr<nuraft::req_msg>& req, ::watzdb::RaftAddServerRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromAddServer(const ::watzdb::RaftAddServerRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::add_server_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillAddServerResponse(const nuraft::ptr<nuraft::resp_msg>& resp, ::watzdb::RaftAddServerResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromAddServer(const RaftAddServerResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::add_server_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // RemoveServer specialized conversion
        void FillRemoveServerRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftRemoveServerRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromRemoveServer(const RaftRemoveServerRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::remove_server_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillRemoveServerResponse(const nuraft::ptr<nuraft::resp_msg>& resp,
                                      ::watzdb::RaftRemoveServerResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromRemoveServer(const RaftRemoveServerResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::remove_server_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // SyncLog specialized conversion
        void FillSyncLogRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftSyncLogRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromSyncLog(const RaftSyncLogRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::sync_log_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillSyncLogResponse(const nuraft::ptr<nuraft::resp_msg>& resp, RaftSyncLogResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromSyncLog(const RaftSyncLogResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::sync_log_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // JoinCluster specialized conversion
        void FillJoinClusterRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftJoinClusterInternalRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                if (entry)
                    FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromJoinCluster(const RaftJoinClusterInternalRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::join_cluster_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillJoinClusterResponse(const nuraft::ptr<nuraft::resp_msg>& resp, RaftJoinClusterInternalResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromJoinCluster(const RaftJoinClusterInternalResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::join_cluster_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // LeaveCluster specialized conversion
        void FillLeaveClusterRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftLeaveClusterInternalRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
            for (auto& entry : req->log_entries()) {
                if (entry)
                    FillProtoFromLogEntry(entry, out->add_entries());
            }
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromLeaveCluster(const RaftLeaveClusterInternalRequest& in) {
            auto req = nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::leave_cluster_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
            for (const auto& e : in.entries()) {
                req->log_entries().push_back(BuildLogEntryFromProto(e));
            }
            return req;
        }

        void FillLeaveClusterResponse(const nuraft::ptr<nuraft::resp_msg>& resp,
                                      RaftLeaveClusterInternalResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromLeaveCluster(const RaftLeaveClusterInternalResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::leave_cluster_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }

        // Ping specialized conversion
        void FillPingRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftPingRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromPing(const RaftPingRequest& in) {
            return nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::ping_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
        }

        void FillPingResponse(const nuraft::ptr<nuraft::resp_msg>& resp, RaftPingResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromPing(const RaftPingResponse& in) {
            return nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::ping_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
        }

        // PreVote specialized conversion
        void FillPreVoteRequest(const nuraft::ptr<nuraft::req_msg>& req, RaftPreVoteRequest* out) {
            FillRequestHeaderFromMsg(*req, out->mutable_header());
        }

        nuraft::ptr<nuraft::req_msg> BuildReqFromPreVote(const RaftPreVoteRequest& in) {
            return nuraft::cs_new<nuraft::req_msg>(
                in.header().term(), nuraft::pre_vote_request, in.header().src(), in.header().dst(),
                in.header().last_log_term(), in.header().last_log_idx(), in.header().commit_idx());
        }

        void FillPreVoteResponse(const nuraft::ptr<nuraft::resp_msg>& resp, RaftPreVoteResponse* out) {
            FillResponseHeaderFromMsg(*resp, out->mutable_header());
        }

        nuraft::ptr<nuraft::resp_msg> BuildRespFromPreVote(const RaftPreVoteResponse& in) {
            auto resp = nuraft::cs_new<nuraft::resp_msg>(
                in.header().term(), nuraft::pre_vote_response, in.header().src(), in.header().dst(),
                in.header().next_idx(), in.header().accepted());
            resp->set_result_code(FromProtoResultCode(in.header().result_code()));
            return resp;
        }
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
        {
            std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> creators;
            creators.push_back(std::make_unique<TracingInterceptorFactory>());
            builder_.experimental().SetInterceptorCreators(std::move(creators));
        }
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
                                                                          const RaftMessageRequest* request,
                                                                          RaftMessageResponse* response) {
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
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = outer_->handler_.get();
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromAppendEntries(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res) {
            FillAppendEntriesResponse(resp_res, response);
        }
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::RequestVote(::grpc::CallbackServerContext* context,
                                                                          const RaftRequestVoteRequest*
                                                                          request,
                                                                          RaftRequestVoteResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromRequestVote(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillRequestVoteResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::InstallSnapshot(::grpc::CallbackServerContext* context,
                                                  const RaftInstallSnapshotRequest* request,
                                                  RaftInstallSnapshotResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = outer_->handler_.get();
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }

        auto req = BuildReqFromInstallSnapshot(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res) {
            FillInstallSnapshotResponse(resp_res, response);
        } else {
            // NuRaft might return nullptr if it's processing async or rejected it
            response->mutable_header()->set_term(request->header().term());
            response->mutable_header()->set_src(request->header().dst());
            response->mutable_header()->set_dst(request->header().src());
            response->mutable_header()->set_accepted(false);
        }
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::AddServer(::grpc::CallbackServerContext* context,
                                            const RaftAddServerRequest* request,
                                            RaftAddServerResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromAddServer(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillAddServerResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor*
    GrpcRpcListener::ServiceImpl::RemoveServer(::grpc::CallbackServerContext* context,
                                               const RaftRemoveServerRequest* request,
                                               RaftRemoveServerResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromRemoveServer(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillRemoveServerResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::SyncLog(::grpc::CallbackServerContext* context,
                                                                      const ::watzdb::RaftSyncLogRequest* request,
                                                                      ::watzdb::RaftSyncLogResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromSyncLog(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillSyncLogResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::JoinCluster(::grpc::CallbackServerContext* context,
                                                                          const ::watzdb::RaftJoinClusterInternalRequest
                                                                          * request,
                                                                          ::watzdb::RaftJoinClusterInternalResponse*
                                                                          response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromJoinCluster(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillJoinClusterResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::LeaveCluster(::grpc::CallbackServerContext* context,
                                                                           const
                                                                           ::watzdb::RaftLeaveClusterInternalRequest*
                                                                           request,
                                                                           ::watzdb::RaftLeaveClusterInternalResponse*
                                                                           response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromLeaveCluster(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillLeaveClusterResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::Ping(::grpc::CallbackServerContext* context,
                                                                   const ::watzdb::RaftPingRequest* request,
                                                                   ::watzdb::RaftPingResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromPing(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillPingResponse(resp_res, response);
        reactor->Finish(::grpc::Status::OK);
        return reactor;
    }

    ::grpc::ServerUnaryReactor* GrpcRpcListener::ServiceImpl::PreVote(::grpc::CallbackServerContext* context,
                                                                      const ::watzdb::RaftPreVoteRequest* request,
                                                                      ::watzdb::RaftPreVoteResponse* response) {
        auto* reactor = context->DefaultReactor();
        if (!outer_->handler_) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "No handler"));
            return reactor;
        }
        nuraft::raft_server* srv = dynamic_cast<nuraft::raft_server*>(outer_->handler_.get());
        if (!srv) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INTERNAL, "Invalid handler type"));
            return reactor;
        }
        auto req = BuildReqFromPreVote(*request);
        if (!req) {
            reactor->Finish(::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "Failed to build request"));
            return reactor;
        }
        auto resp_res = process_req(srv, *req);
        if (resp_res)
            FillPreVoteResponse(resp_res, response);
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
        auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(
            send_timeout_ms ? send_timeout_ms : 30000);

        switch (req->get_type()) {
        case nuraft::append_entries_request:
            {
                auto* request = new ::watzdb::RaftAppendEntriesRequest();
                FillAppendEntriesRequest(req, request);
                auto* reply = new ::watzdb::RaftAppendEntriesResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->AppendEntries(context, request, reply,
                                              [request, reply, context, when_done, req](::grpc::Status status) {
                                                  std::unique_ptr<::watzdb::RaftAppendEntriesRequest> req_p(request);
                                                  std::unique_ptr<::watzdb::RaftAppendEntriesResponse> reply_p(reply);
                                                  std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                  nuraft::ptr<nuraft::resp_msg> r;
                                                  nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                  if (!status.ok()) {
                                                      r = nuraft::cs_new<nuraft::resp_msg>(
                                                          req->get_term(), nuraft::append_entries_response,
                                                          req->get_dst(), req->get_src(), 0L, false);
                                                      r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                  } else {
                                                      r = BuildRespFromAppendEntries(*reply_p);
                                                  }
                                                  when_done(r, no_ex);
                                              });
                break;
            }
        case nuraft::request_vote_request:
            {
                auto* request = new ::watzdb::RaftRequestVoteRequest();
                FillRequestVoteRequest(req, request);
                auto* reply = new ::watzdb::RaftRequestVoteResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->RequestVote(context, request, reply,
                                            [request, reply, context, when_done, req](::grpc::Status status) {
                                                std::unique_ptr<::watzdb::RaftRequestVoteRequest> req_p(request);
                                                std::unique_ptr<::watzdb::RaftRequestVoteResponse> reply_p(reply);
                                                std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                nuraft::ptr<nuraft::resp_msg> r;
                                                nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                if (!status.ok()) {
                                                    r = nuraft::cs_new<nuraft::resp_msg>(
                                                        req->get_term(), nuraft::request_vote_response, req->get_dst(),
                                                        req->get_src(), 0L, false);
                                                    r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                } else {
                                                    r = BuildRespFromRequestVote(*reply_p);
                                                }
                                                when_done(r, no_ex);
                                            });
                break;
            }
        case nuraft::install_snapshot_request:
            {
                auto* request = new ::watzdb::RaftInstallSnapshotRequest();
                FillInstallSnapshotRequest(req, request);
                auto* reply = new ::watzdb::RaftInstallSnapshotResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->InstallSnapshot(context, request, reply,
                                                [request, reply, context, when_done, req](::grpc::Status status) {
                                                    std::unique_ptr<::watzdb::RaftInstallSnapshotRequest>
                                                        req_p(request);
                                                    std::unique_ptr<::watzdb::RaftInstallSnapshotResponse> reply_p(
                                                        reply);
                                                    std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                    nuraft::ptr<nuraft::resp_msg> r;
                                                    nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                    if (!status.ok()) {
                                                        r = nuraft::cs_new<nuraft::resp_msg>(
                                                            req->get_term(), nuraft::install_snapshot_response,
                                                            req->get_dst(), req->get_src(), 0L, false);
                                                        r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                    } else {
                                                        r = BuildRespFromInstallSnapshot(*reply_p);
                                                    }
                                                    when_done(r, no_ex);
                                                });
                break;
            }
        case nuraft::add_server_request:
            {
                auto* request = new ::watzdb::RaftAddServerRequest();
                FillAddServerRequest(req, request);
                auto* reply = new ::watzdb::RaftAddServerResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->AddServer(context, request, reply,
                                          [request, reply, context, when_done, req](::grpc::Status status) {
                                              std::unique_ptr<::watzdb::RaftAddServerRequest> req_p(request);
                                              std::unique_ptr<::watzdb::RaftAddServerResponse> reply_p(reply);
                                              std::unique_ptr<::grpc::ClientContext> context_p(context);
                                              nuraft::ptr<nuraft::resp_msg> r;
                                              nuraft::ptr<nuraft::rpc_exception> no_ex;
                                              if (!status.ok()) {
                                                  r = nuraft::cs_new<nuraft::resp_msg>(
                                                      req->get_term(), nuraft::add_server_response, req->get_dst(),
                                                      req->get_src(), 0L, false);
                                                  r->set_result_code(nuraft::cmd_result_code::FAILED);
                                              } else {
                                                  r = BuildRespFromAddServer(*reply_p);
                                              }
                                              when_done(r, no_ex);
                                          });
                break;
            }
        case nuraft::remove_server_request:
            {
                auto* request = new ::watzdb::RaftRemoveServerRequest();
                FillRemoveServerRequest(req, request);
                auto* reply = new ::watzdb::RaftRemoveServerResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->RemoveServer(context, request, reply,
                                             [request, reply, context, when_done, req](::grpc::Status status) {
                                                 std::unique_ptr<::watzdb::RaftRemoveServerRequest> req_p(request);
                                                 std::unique_ptr<::watzdb::RaftRemoveServerResponse> reply_p(reply);
                                                 std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                 nuraft::ptr<nuraft::resp_msg> r;
                                                 nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                 if (!status.ok()) {
                                                     r = nuraft::cs_new<nuraft::resp_msg>(
                                                         req->get_term(), nuraft::remove_server_response,
                                                         req->get_dst(), req->get_src(), 0L, false);
                                                     r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                 } else {
                                                     r = BuildRespFromRemoveServer(*reply_p);
                                                 }
                                                 when_done(r, no_ex);
                                             });
                break;
            }
        case nuraft::sync_log_request:
            {
                auto* request = new ::watzdb::RaftSyncLogRequest();
                FillSyncLogRequest(req, request);
                auto* reply = new ::watzdb::RaftSyncLogResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->SyncLog(context, request, reply,
                                        [request, reply, context, when_done, req](::grpc::Status status) {
                                            std::unique_ptr<::watzdb::RaftSyncLogRequest> req_p(request);
                                            std::unique_ptr<::watzdb::RaftSyncLogResponse> reply_p(reply);
                                            std::unique_ptr<::grpc::ClientContext> context_p(context);
                                            nuraft::ptr<nuraft::resp_msg> r;
                                            nuraft::ptr<nuraft::rpc_exception> no_ex;
                                            if (!status.ok()) {
                                                r = nuraft::cs_new<nuraft::resp_msg>(
                                                    req->get_term(), nuraft::sync_log_response, req->get_dst(),
                                                    req->get_src(), 0L, false);
                                                r->set_result_code(nuraft::cmd_result_code::FAILED);
                                            } else {
                                                r = BuildRespFromSyncLog(*reply_p);
                                            }
                                            when_done(r, no_ex);
                                        });
                break;
            }
        case nuraft::join_cluster_request:
            {
                auto* request = new ::watzdb::RaftJoinClusterInternalRequest();
                FillJoinClusterRequest(req, request);
                auto* reply = new ::watzdb::RaftJoinClusterInternalResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->JoinCluster(context, request, reply,
                                            [request, reply, context, when_done, req](::grpc::Status status) {
                                                std::unique_ptr<::watzdb::RaftJoinClusterInternalRequest>
                                                    req_p(request);
                                                std::unique_ptr<::watzdb::RaftJoinClusterInternalResponse> reply_p(
                                                    reply);
                                                std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                nuraft::ptr<nuraft::resp_msg> r;
                                                nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                if (!status.ok()) {
                                                    r = nuraft::cs_new<nuraft::resp_msg>(
                                                        req->get_term(), nuraft::join_cluster_response, req->get_dst(),
                                                        req->get_src(), 0L, false);
                                                    r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                } else {
                                                    r = BuildRespFromJoinCluster(*reply_p);
                                                }
                                                when_done(r, no_ex);
                                            });
                break;
            }
        case nuraft::leave_cluster_request:
            {
                auto* request = new ::watzdb::RaftLeaveClusterInternalRequest();
                FillLeaveClusterRequest(req, request);
                auto* reply = new ::watzdb::RaftLeaveClusterInternalResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->LeaveCluster(context, request, reply,
                                             [request, reply, context, when_done, req](::grpc::Status status) {
                                                 std::unique_ptr<::watzdb::RaftLeaveClusterInternalRequest> req_p(
                                                     request);
                                                 std::unique_ptr<::watzdb::RaftLeaveClusterInternalResponse> reply_p(
                                                     reply);
                                                 std::unique_ptr<::grpc::ClientContext> context_p(context);
                                                 nuraft::ptr<nuraft::resp_msg> r;
                                                 nuraft::ptr<nuraft::rpc_exception> no_ex;
                                                 if (!status.ok()) {
                                                     r = nuraft::cs_new<nuraft::resp_msg>(
                                                         req->get_term(), nuraft::leave_cluster_response,
                                                         req->get_dst(), req->get_src(), 0L, false);
                                                     r->set_result_code(nuraft::cmd_result_code::FAILED);
                                                 } else {
                                                     r = BuildRespFromLeaveCluster(*reply_p);
                                                 }
                                                 when_done(r, no_ex);
                                             });
                break;
            }
        case nuraft::ping_request:
            {
                auto* request = new ::watzdb::RaftPingRequest();
                FillPingRequest(req, request);
                auto* reply = new ::watzdb::RaftPingResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->Ping(context, request, reply,
                                     [request, reply, context, when_done, req](::grpc::Status status) {
                                         std::unique_ptr<::watzdb::RaftPingRequest> req_p(request);
                                         std::unique_ptr<::watzdb::RaftPingResponse> reply_p(reply);
                                         std::unique_ptr<::grpc::ClientContext> context_p(context);
                                         nuraft::ptr<nuraft::resp_msg> r;
                                         nuraft::ptr<nuraft::rpc_exception> no_ex;
                                         if (!status.ok()) {
                                             r = nuraft::cs_new<nuraft::resp_msg>(
                                                 req->get_term(), nuraft::ping_response, req->get_dst(), req->get_src(),
                                                 0L, false);
                                             r->set_result_code(nuraft::cmd_result_code::FAILED);
                                         } else {
                                             r = BuildRespFromPing(*reply_p);
                                         }
                                         when_done(r, no_ex);
                                     });
                break;
            }
        case nuraft::pre_vote_request:
            {
                auto* request = new ::watzdb::RaftPreVoteRequest();
                FillPreVoteRequest(req, request);
                auto* reply = new ::watzdb::RaftPreVoteResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->PreVote(context, request, reply,
                                        [request, reply, context, when_done, req](::grpc::Status status) {
                                            std::unique_ptr<::watzdb::RaftPreVoteRequest> req_p(request);
                                            std::unique_ptr<::watzdb::RaftPreVoteResponse> reply_p(reply);
                                            std::unique_ptr<::grpc::ClientContext> context_p(context);
                                            nuraft::ptr<nuraft::resp_msg> r;
                                            nuraft::ptr<nuraft::rpc_exception> no_ex;
                                            if (!status.ok()) {
                                                r = nuraft::cs_new<nuraft::resp_msg>(
                                                    req->get_term(), nuraft::pre_vote_response, req->get_dst(),
                                                    req->get_src(), 0L, false);
                                                r->set_result_code(nuraft::cmd_result_code::FAILED);
                                            } else {
                                                r = BuildRespFromPreVote(*reply_p);
                                            }
                                            when_done(r, no_ex);
                                        });
                break;
            }
        default:
            {
                auto* request = new ::watzdb::RaftMessageRequest();
                FillProtoFromReq(req, request);
                auto* reply = new ::watzdb::RaftMessageResponse();
                auto* context = new ::grpc::ClientContext();
                context->set_deadline(deadline);
                stub_->async()->SendMessage(context, request, reply,
                                            [request, reply, context, when_done, req](::grpc::Status status) {
                                                std::unique_ptr<::watzdb::RaftMessageRequest> req_p(request);
                                                std::unique_ptr<::watzdb::RaftMessageResponse> reply_p(reply);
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
