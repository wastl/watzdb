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
                                std::string* status_out) {
    return proxy_->ScanCollectFull(req, limit, out_kvs, status_out);
}

} // namespace watzdb
