#ifndef WATZDB_TEST_MOCKS_H
#define WATZDB_TEST_MOCKS_H

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"
#include "services/common/raft/raft_node.h"

namespace watzdb {
    template <typename T>
    class MockServerWriter : public grpc::ServerWriterInterface<T> {
    public:
        MOCK_METHOD(bool, Write, (const T& msg, ::grpc::WriteOptions options), (override));

        bool Write(const T& msg) { return Write(msg, grpc::WriteOptions()); }
    };

    class MockRaftNode : public raft::RaftNode {
    public:
        MockRaftNode(const raft::RaftConfig& cfg) : RaftNode(cfg) {
        }

        MOCK_METHOD(absl::Status, ApplyEntry, (const RaftAppLogEntry& entry), (override));
        MOCK_METHOD(bool, IsLeader, (), (override));
        MOCK_METHOD(bool, IsLeaderInQuorum, (), (override));
        MOCK_METHOD(bool, IsHealthy, (), (override));
        MOCK_METHOD(void, SetRoleChangeCallback, (std::function<void(nuraft::srv_role)> cb), (override));
    };

    class MockWatzmannStub : public Watzmann::StubInterface {
    public:
        MOCK_METHOD(::grpc::Status, RegisterWatzlet,
                    (::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest& request, ::watzdb::
                        RegisterWatzletResponse* response), (override));
        MOCK_METHOD(::grpc::Status, UnregisterWatzlet,
                    (::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest& request, ::watzdb::
                        UnregisterWatzletResponse* response), (override));
        MOCK_METHOD(::grpc::Status, RegisterWatzup,
                    (::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest& request, ::watzdb::
                        RegisterWatzupResponse* response), (override));
        MOCK_METHOD(::grpc::Status, UnregisterWatzup,
                    (::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest& request, ::watzdb::
                        UnregisterWatzupResponse* response), (override));
        MOCK_METHOD(::grpc::Status, Lookup,
                    (::grpc::ClientContext* context, const ::watzdb::LookupRequest& request, ::watzdb::LookupResponse*
                        response), (override));
        MOCK_METHOD(::grpc::Status, LookupBatch,
                    (::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest& request, ::watzdb::
                        LookupBatchResponse* response), (override));
        MOCK_METHOD(::grpc::Status, JoinCluster,
                    (::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest& request, ::watzdb::
                        WatzmannJoinClusterResponse* response), (override));
        MOCK_METHOD(::grpc::Status, ListWatzlets,
                    (::grpc::ClientContext* context, const ::watzdb::ListWatzletsRequest& request, ::watzdb::
                        ListWatzletsResponse* response), (override));

        grpc::ClientAsyncResponseReaderInterface<RegisterWatzletResponse>* AsyncRegisterWatzletRaw(
            grpc::ClientContext* context, const RegisterWatzletRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<RegisterWatzletResponse>* PrepareAsyncRegisterWatzletRaw(
            grpc::ClientContext* context, const RegisterWatzletRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<UnregisterWatzletResponse>* AsyncUnregisterWatzletRaw(
            grpc::ClientContext* context, const UnregisterWatzletRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<UnregisterWatzletResponse>* PrepareAsyncUnregisterWatzletRaw(
            grpc::ClientContext* context, const UnregisterWatzletRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<RegisterWatzupResponse>* AsyncRegisterWatzupRaw(
            grpc::ClientContext* context, const RegisterWatzupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<RegisterWatzupResponse>* PrepareAsyncRegisterWatzupRaw(
            grpc::ClientContext* context, const RegisterWatzupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<UnregisterWatzupResponse>* AsyncUnregisterWatzupRaw(
            grpc::ClientContext* context, const UnregisterWatzupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<UnregisterWatzupResponse>* PrepareAsyncUnregisterWatzupRaw(
            grpc::ClientContext* context, const UnregisterWatzupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<LookupResponse>* AsyncLookupRaw(
            grpc::ClientContext* context, const LookupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<LookupResponse>* PrepareAsyncLookupRaw(
            grpc::ClientContext* context, const LookupRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<LookupBatchResponse>* AsyncLookupBatchRaw(
            grpc::ClientContext* context, const LookupBatchRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<LookupBatchResponse>* PrepareAsyncLookupBatchRaw(
            grpc::ClientContext* context, const LookupBatchRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<WatzmannJoinClusterResponse>* AsyncJoinClusterRaw(
            grpc::ClientContext* context, const WatzmannJoinClusterRequest& request,
            grpc::CompletionQueue* cq) override { return nullptr; }

        grpc::ClientAsyncResponseReaderInterface<WatzmannJoinClusterResponse>* PrepareAsyncJoinClusterRaw(
            grpc::ClientContext* context, const WatzmannJoinClusterRequest& request,
            grpc::CompletionQueue* cq) override { return nullptr; }

        grpc::ClientAsyncResponseReaderInterface<ListWatzletsResponse>* AsyncListWatzletsRaw(
            grpc::ClientContext* context, const ListWatzletsRequest& request,
            grpc::CompletionQueue* cq) override { return nullptr; }

        grpc::ClientAsyncResponseReaderInterface<ListWatzletsResponse>* PrepareAsyncListWatzletsRaw(
            grpc::ClientContext* context, const ListWatzletsRequest& request,
            grpc::CompletionQueue* cq) override { return nullptr; }

        class async_mock : public async_interface {
        public:
            void RegisterWatzlet(grpc::ClientContext* context, const RegisterWatzletRequest* request,
                                 RegisterWatzletResponse* response, std::function<void(grpc::Status)>) override {
            }

            void RegisterWatzlet(grpc::ClientContext* context, const RegisterWatzletRequest* request,
                                 RegisterWatzletResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void UnregisterWatzlet(grpc::ClientContext* context, const UnregisterWatzletRequest* request,
                                   UnregisterWatzletResponse* response, std::function<void(grpc::Status)>) override {
            }

            void UnregisterWatzlet(grpc::ClientContext* context, const UnregisterWatzletRequest* request,
                                   UnregisterWatzletResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void RegisterWatzup(grpc::ClientContext* context, const RegisterWatzupRequest* request,
                                RegisterWatzupResponse* response, std::function<void(grpc::Status)>) override {
            }

            void RegisterWatzup(grpc::ClientContext* context, const RegisterWatzupRequest* request,
                                RegisterWatzupResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void UnregisterWatzup(grpc::ClientContext* context, const UnregisterWatzupRequest* request,
                                  UnregisterWatzupResponse* response, std::function<void(grpc::Status)>) override {
            }

            void UnregisterWatzup(grpc::ClientContext* context, const UnregisterWatzupRequest* request,
                                  UnregisterWatzupResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void Lookup(grpc::ClientContext* context, const LookupRequest* request, LookupResponse* response,
                        std::function<void(grpc::Status)>) override {
            }

            void Lookup(grpc::ClientContext* context, const LookupRequest* request, LookupResponse* response,
                        grpc::ClientUnaryReactor* reactor) override {
            }

            void LookupBatch(grpc::ClientContext* context, const LookupBatchRequest* request,
                             LookupBatchResponse* response, std::function<void(grpc::Status)>) override {
            }

            void LookupBatch(grpc::ClientContext* context, const LookupBatchRequest* request,
                             LookupBatchResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void JoinCluster(grpc::ClientContext* context, const WatzmannJoinClusterRequest* request,
                             WatzmannJoinClusterResponse* response, std::function<void(grpc::Status)>) override {
            }

            void JoinCluster(grpc::ClientContext* context, const WatzmannJoinClusterRequest* request,
                             WatzmannJoinClusterResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            ~async_mock() override = default;

            void ListWatzlets(grpc::ClientContext* context, const ListWatzletsRequest* request,
                              ListWatzletsResponse* response, std::function<void(grpc::Status)>) override {
            };

            void ListWatzlets(grpc::ClientContext* context, const ListWatzletsRequest* request,
                              ListWatzletsResponse* response, grpc::ClientUnaryReactor* reactor) override {
            };
        };

        async_interface* async() override { return &async_stub_; }

    private:
        async_mock async_stub_;
    };

    class MockWatzletStub : public Watzlet::StubInterface {
    public:
        MOCK_METHOD(::grpc::Status, Put,
                    (::grpc::ClientContext* context, const ::watzdb::PutRequest& request, ::watzdb::PutResponse*
                        response), (override));
        MOCK_METHOD(::grpc::Status, Get,
                    (::grpc::ClientContext* context, const ::watzdb::GetRequest& request, ::watzdb::GetResponse*
                        response), (override));
        MOCK_METHOD(::grpc::Status, Delete,
                    (::grpc::ClientContext* context, const ::watzdb::DeleteRequest& request, ::watzdb::DeleteResponse*
                        response), (override));
        MOCK_METHOD(::grpc::Status, DeleteRange,
                    (::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest& request, ::watzdb::
                        DeleteRangeResponse* response), (override));
        MOCK_METHOD(::grpc::Status, JoinCluster,
                    (::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest& request, ::watzdb::
                        JoinClusterResponse* response), (override));

        grpc::ClientReaderInterface<ScanResponse>*
        ScanRaw(grpc::ClientContext* context, const ScanRequest& request) override { return nullptr; }

        grpc::ClientWriterInterface<WriteBatchRequest>* WriteBatchRaw(grpc::ClientContext* context,
                                                                      WriteBatchResponse* response) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<PutResponse>* AsyncPutRaw(
            grpc::ClientContext* context, const PutRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<PutResponse>* PrepareAsyncPutRaw(
            grpc::ClientContext* context, const PutRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<GetResponse>* AsyncGetRaw(
            grpc::ClientContext* context, const GetRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<GetResponse>* PrepareAsyncGetRaw(
            grpc::ClientContext* context, const GetRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<DeleteResponse>* AsyncDeleteRaw(
            grpc::ClientContext* context, const DeleteRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<DeleteResponse>* PrepareAsyncDeleteRaw(
            grpc::ClientContext* context, const DeleteRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<DeleteRangeResponse>* AsyncDeleteRangeRaw(
            grpc::ClientContext* context, const DeleteRangeRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<DeleteRangeResponse>* PrepareAsyncDeleteRangeRaw(
            grpc::ClientContext* context, const DeleteRangeRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<JoinClusterResponse>* AsyncJoinClusterRaw(
            grpc::ClientContext* context, const JoinClusterRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncResponseReaderInterface<JoinClusterResponse>* PrepareAsyncJoinClusterRaw(
            grpc::ClientContext* context, const JoinClusterRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncReaderInterface<ScanResponse>* AsyncScanRaw(grpc::ClientContext* context,
                                                                     const ScanRequest& request,
                                                                     grpc::CompletionQueue* cq, void* tag) override {
            return nullptr;
        }

        grpc::ClientAsyncReaderInterface<ScanResponse>* PrepareAsyncScanRaw(
            grpc::ClientContext* context, const ScanRequest& request, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        grpc::ClientAsyncWriterInterface<WriteBatchRequest>* AsyncWriteBatchRaw(
            grpc::ClientContext* context, WriteBatchResponse* response, grpc::CompletionQueue* cq, void* tag) override {
            return nullptr;
        }

        grpc::ClientAsyncWriterInterface<WriteBatchRequest>* PrepareAsyncWriteBatchRaw(
            grpc::ClientContext* context, WriteBatchResponse* response, grpc::CompletionQueue* cq) override {
            return nullptr;
        }

        class async_mock : public async_interface {
        public:
            void Put(grpc::ClientContext* context, const PutRequest* request, PutResponse* response,
                     std::function<void(grpc::Status)>) override {
            }

            void Put(grpc::ClientContext* context, const PutRequest* request, PutResponse* response,
                     grpc::ClientUnaryReactor* reactor) override {
            }

            void Get(grpc::ClientContext* context, const GetRequest* request, GetResponse* response,
                     std::function<void(grpc::Status)>) override {
            }

            void Get(grpc::ClientContext* context, const GetRequest* request, GetResponse* response,
                     grpc::ClientUnaryReactor* reactor) override {
            }

            void Delete(grpc::ClientContext* context, const DeleteRequest* request, DeleteResponse* response,
                        std::function<void(grpc::Status)>) override {
            }

            void Delete(grpc::ClientContext* context, const DeleteRequest* request, DeleteResponse* response,
                        grpc::ClientUnaryReactor* reactor) override {
            }

            void DeleteRange(grpc::ClientContext* context, const DeleteRangeRequest* request,
                             DeleteRangeResponse* response, std::function<void(grpc::Status)>) override {
            }

            void DeleteRange(grpc::ClientContext* context, const DeleteRangeRequest* request,
                             DeleteRangeResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }

            void Scan(grpc::ClientContext* context, const ScanRequest* request,
                      grpc::ClientReadReactor<ScanResponse>* reactor) override {
            }

            void WriteBatch(grpc::ClientContext* context, WriteBatchResponse* response,
                            grpc::ClientWriteReactor<WriteBatchRequest>* reactor) override {
            }

            void JoinCluster(grpc::ClientContext* context, const JoinClusterRequest* request,
                             JoinClusterResponse* response, std::function<void(grpc::Status)>) override {
            }

            void JoinCluster(grpc::ClientContext* context, const JoinClusterRequest* request,
                             JoinClusterResponse* response, grpc::ClientUnaryReactor* reactor) override {
            }
        };

        async_interface* async() override { return &async_stub_; }

    private:
        async_mock async_stub_;
    };
} // namespace watzdb

#endif // WATZDB_TEST_MOCKS_H
