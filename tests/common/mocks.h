#ifndef WATZDB_TEST_MOCKS_H
#define WATZDB_TEST_MOCKS_H

#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>
#include "watzmann.grpc.pb.h"
#include "watzlet.grpc.pb.h"
#include "services/common/raft/raft_node.h"

namespace watzdb {

template <typename T>
class MockServerWriter : public ::grpc::ServerWriterInterface<T> {
public:
    MOCK_METHOD(bool, Write, (const T& msg, ::grpc::WriteOptions options), (override));
    bool Write(const T& msg) { return Write(msg, ::grpc::WriteOptions()); }
};

class MockRaftNode : public raft::RaftNode {
public:
    MockRaftNode(const raft::RaftConfig& cfg) : raft::RaftNode(cfg) {}
    MOCK_METHOD(absl::Status, ApplyEntry, (const RaftAppLogEntry& entry), (override));
    MOCK_METHOD(bool, isLeader, (), (override));
    MOCK_METHOD(void, SetRoleChangeCallback, (std::function<void(nuraft::srv_role)> cb), (override));
};

class MockWatzmannStub : public Watzmann::StubInterface {
public:
    MOCK_METHOD(::grpc::Status, RegisterWatzlet, (::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest& request, ::watzdb::RegisterWatzletResponse* response), (override));
    MOCK_METHOD(::grpc::Status, UnregisterWatzlet, (::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest& request, ::watzdb::UnregisterWatzletResponse* response), (override));
    MOCK_METHOD(::grpc::Status, RegisterWatzup, (::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest& request, ::watzdb::RegisterWatzupResponse* response), (override));
    MOCK_METHOD(::grpc::Status, UnregisterWatzup, (::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest& request, ::watzdb::UnregisterWatzupResponse* response), (override));
    MOCK_METHOD(::grpc::Status, Lookup, (::grpc::ClientContext* context, const ::watzdb::LookupRequest& request, ::watzdb::LookupResponse* response), (override));
    MOCK_METHOD(::grpc::Status, LookupBatch, (::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest& request, ::watzdb::LookupBatchResponse* response), (override));
    MOCK_METHOD(::grpc::Status, JoinCluster, (::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest& request, ::watzdb::WatzmannJoinClusterResponse* response), (override));

    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::RegisterWatzletResponse>* AsyncRegisterWatzletRaw(::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::RegisterWatzletResponse>* PrepareAsyncRegisterWatzletRaw(::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::UnregisterWatzletResponse>* AsyncUnregisterWatzletRaw(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::UnregisterWatzletResponse>* PrepareAsyncUnregisterWatzletRaw(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::RegisterWatzupResponse>* AsyncRegisterWatzupRaw(::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::RegisterWatzupResponse>* PrepareAsyncRegisterWatzupRaw(::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::UnregisterWatzupResponse>* AsyncUnregisterWatzupRaw(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::UnregisterWatzupResponse>* PrepareAsyncUnregisterWatzupRaw(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::LookupResponse>* AsyncLookupRaw(::grpc::ClientContext* context, const ::watzdb::LookupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::LookupResponse>* PrepareAsyncLookupRaw(::grpc::ClientContext* context, const ::watzdb::LookupRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::LookupBatchResponse>* AsyncLookupBatchRaw(::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::LookupBatchResponse>* PrepareAsyncLookupBatchRaw(::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::WatzmannJoinClusterResponse>* AsyncJoinClusterRaw(::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::WatzmannJoinClusterResponse>* PrepareAsyncJoinClusterRaw(::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }

    class async_mock : public Watzmann::StubInterface::async_interface {
    public:
        void RegisterWatzlet(::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest* request, ::watzdb::RegisterWatzletResponse* response, std::function<void(::grpc::Status)>) override {}
        void RegisterWatzlet(::grpc::ClientContext* context, const ::watzdb::RegisterWatzletRequest* request, ::watzdb::RegisterWatzletResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void UnregisterWatzlet(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest* request, ::watzdb::UnregisterWatzletResponse* response, std::function<void(::grpc::Status)>) override {}
        void UnregisterWatzlet(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzletRequest* request, ::watzdb::UnregisterWatzletResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void RegisterWatzup(::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest* request, ::watzdb::RegisterWatzupResponse* response, std::function<void(::grpc::Status)>) override {}
        void RegisterWatzup(::grpc::ClientContext* context, const ::watzdb::RegisterWatzupRequest* request, ::watzdb::RegisterWatzupResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void UnregisterWatzup(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest* request, ::watzdb::UnregisterWatzupResponse* response, std::function<void(::grpc::Status)>) override {}
        void UnregisterWatzup(::grpc::ClientContext* context, const ::watzdb::UnregisterWatzupRequest* request, ::watzdb::UnregisterWatzupResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void Lookup(::grpc::ClientContext* context, const ::watzdb::LookupRequest* request, ::watzdb::LookupResponse* response, std::function<void(::grpc::Status)>) override {}
        void Lookup(::grpc::ClientContext* context, const ::watzdb::LookupRequest* request, ::watzdb::LookupResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void LookupBatch(::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest* request, ::watzdb::LookupBatchResponse* response, std::function<void(::grpc::Status)>) override {}
        void LookupBatch(::grpc::ClientContext* context, const ::watzdb::LookupBatchRequest* request, ::watzdb::LookupBatchResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void JoinCluster(::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest* request, ::watzdb::WatzmannJoinClusterResponse* response, std::function<void(::grpc::Status)>) override {}
        void JoinCluster(::grpc::ClientContext* context, const ::watzdb::WatzmannJoinClusterRequest* request, ::watzdb::WatzmannJoinClusterResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
    };
    Watzmann::StubInterface::async_interface* async() override { return &async_stub_; }
private:
    async_mock async_stub_;
};

class MockWatzletStub : public Watzlet::StubInterface {
public:
    MOCK_METHOD(::grpc::Status, Put, (::grpc::ClientContext* context, const ::watzdb::PutRequest& request, ::watzdb::PutResponse* response), (override));
    MOCK_METHOD(::grpc::Status, Get, (::grpc::ClientContext* context, const ::watzdb::GetRequest& request, ::watzdb::GetResponse* response), (override));
    MOCK_METHOD(::grpc::Status, Delete, (::grpc::ClientContext* context, const ::watzdb::DeleteRequest& request, ::watzdb::DeleteResponse* response), (override));
    MOCK_METHOD(::grpc::Status, DeleteRange, (::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest& request, ::watzdb::DeleteRangeResponse* response), (override));
    MOCK_METHOD(::grpc::Status, JoinCluster, (::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest& request, ::watzdb::JoinClusterResponse* response), (override));

    ::grpc::ClientReaderInterface<::watzdb::ScanResponse>* ScanRaw(::grpc::ClientContext* context, const ::watzdb::ScanRequest& request) override { return nullptr; }
    ::grpc::ClientWriterInterface<::watzdb::WriteBatchRequest>* WriteBatchRaw(::grpc::ClientContext* context, ::watzdb::WriteBatchResponse* response) override { return nullptr; }

    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::PutResponse>* AsyncPutRaw(::grpc::ClientContext* context, const ::watzdb::PutRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::PutResponse>* PrepareAsyncPutRaw(::grpc::ClientContext* context, const ::watzdb::PutRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::GetResponse>* AsyncGetRaw(::grpc::ClientContext* context, const ::watzdb::GetRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::GetResponse>* PrepareAsyncGetRaw(::grpc::ClientContext* context, const ::watzdb::GetRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::DeleteResponse>* AsyncDeleteRaw(::grpc::ClientContext* context, const ::watzdb::DeleteRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::DeleteResponse>* PrepareAsyncDeleteRaw(::grpc::ClientContext* context, const ::watzdb::DeleteRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::DeleteRangeResponse>* AsyncDeleteRangeRaw(::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::DeleteRangeResponse>* PrepareAsyncDeleteRangeRaw(::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::JoinClusterResponse>* AsyncJoinClusterRaw(::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncResponseReaderInterface<::watzdb::JoinClusterResponse>* PrepareAsyncJoinClusterRaw(::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncReaderInterface<::watzdb::ScanResponse>* AsyncScanRaw(::grpc::ClientContext* context, const ::watzdb::ScanRequest& request, ::grpc::CompletionQueue* cq, void* tag) override { return nullptr; }
    ::grpc::ClientAsyncReaderInterface<::watzdb::ScanResponse>* PrepareAsyncScanRaw(::grpc::ClientContext* context, const ::watzdb::ScanRequest& request, ::grpc::CompletionQueue* cq) override { return nullptr; }
    ::grpc::ClientAsyncWriterInterface<::watzdb::WriteBatchRequest>* AsyncWriteBatchRaw(::grpc::ClientContext* context, ::watzdb::WriteBatchResponse* response, ::grpc::CompletionQueue* cq, void* tag) override { return nullptr; }
    ::grpc::ClientAsyncWriterInterface<::watzdb::WriteBatchRequest>* PrepareAsyncWriteBatchRaw(::grpc::ClientContext* context, ::watzdb::WriteBatchResponse* response, ::grpc::CompletionQueue* cq) override { return nullptr; }

    class async_mock : public Watzlet::StubInterface::async_interface {
    public:
        void Put(::grpc::ClientContext* context, const ::watzdb::PutRequest* request, ::watzdb::PutResponse* response, std::function<void(::grpc::Status)>) override {}
        void Put(::grpc::ClientContext* context, const ::watzdb::PutRequest* request, ::watzdb::PutResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void Get(::grpc::ClientContext* context, const ::watzdb::GetRequest* request, ::watzdb::GetResponse* response, std::function<void(::grpc::Status)>) override {}
        void Get(::grpc::ClientContext* context, const ::watzdb::GetRequest* request, ::watzdb::GetResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void Delete(::grpc::ClientContext* context, const ::watzdb::DeleteRequest* request, ::watzdb::DeleteResponse* response, std::function<void(::grpc::Status)>) override {}
        void Delete(::grpc::ClientContext* context, const ::watzdb::DeleteRequest* request, ::watzdb::DeleteResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void DeleteRange(::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest* request, ::watzdb::DeleteRangeResponse* response, std::function<void(::grpc::Status)>) override {}
        void DeleteRange(::grpc::ClientContext* context, const ::watzdb::DeleteRangeRequest* request, ::watzdb::DeleteRangeResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
        void Scan(::grpc::ClientContext* context, const ::watzdb::ScanRequest* request, ::grpc::ClientReadReactor< ::watzdb::ScanResponse>* reactor) override {}
        void WriteBatch(::grpc::ClientContext* context, ::watzdb::WriteBatchResponse* response, ::grpc::ClientWriteReactor< ::watzdb::WriteBatchRequest>* reactor) override {}
        void JoinCluster(::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest* request, ::watzdb::JoinClusterResponse* response, std::function<void(::grpc::Status)>) override {}
        void JoinCluster(::grpc::ClientContext* context, const ::watzdb::JoinClusterRequest* request, ::watzdb::JoinClusterResponse* response, ::grpc::ClientUnaryReactor* reactor) override {}
    };
    Watzlet::StubInterface::async_interface* async() override { return &async_stub_; }
private:
    async_mock async_stub_;
};

} // namespace watzdb

#endif // WATZDB_TEST_MOCKS_H
