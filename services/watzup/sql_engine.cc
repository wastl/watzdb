/**
 * @file sql_engine.cc
 * @brief Watzup IStorageBackend adapter implementation.
 */
#include "sql_engine.h"
#include "services/watzup/watzup_service.h"

namespace watzdb {

void WatzupStorageBackend::Get(const GetRequest& req, GetResponse& resp) {
    proxy_->GetSync(&req, &resp);
}

void WatzupStorageBackend::Put(const PutRequest& req, PutResponse& resp) {
    proxy_->PutSync(&req, &resp);
}

bool WatzupStorageBackend::Scan(const ScanRequest& req, int32_t limit,
                                std::vector<std::pair<std::string, Value>>& out_kvs,
                                std::string* status_out,
                                std::vector<std::string>* contributing_tasks) {
    // For SQL scans we fan out to all shard leaders so that rows stored on
    // any shard are included in the result set.
    return proxy_->ScanCollectAllShards(req, limit, out_kvs, contributing_tasks, status_out);
}

} // namespace watzdb
