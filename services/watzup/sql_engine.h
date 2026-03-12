/**
 * @file sql_engine.h
 * @brief Watzup IStorageBackend adapter for the unified SQL engine.
 *
 * Provides @ref watzdb::WatzupStorageBackend which implements
 * @ref watzdb::sql::IStorageBackend by delegating to WatzupProxyImpl.
 * This allows the shared SqlEngine to execute SQL queries through the
 * watzup proxy service.
 */
#ifndef WATZDB_WATZUP_SQL_ENGINE_H
#define WATZDB_WATZUP_SQL_ENGINE_H

#include "services/common/sql/SqlEngine.h"

namespace watzdb {

class WatzupProxyImpl;

/**
 * @brief IStorageBackend adapter that delegates to WatzupProxyImpl.
 *
 * Translates the generic IStorageBackend interface into calls on the
 * WatzupProxyImpl proxy, which routes requests to the appropriate watzlet
 * shards via gRPC.
 */
class WatzupStorageBackend : public sql::IStorageBackend {
public:
    /// @brief Construct with a non-owning pointer to the proxy service.
    explicit WatzupStorageBackend(WatzupProxyImpl* proxy) : proxy_(proxy) {}

    void Get(const GetRequest& req, GetResponse& resp) override;
    void Put(const PutRequest& req, PutResponse& resp) override;
    bool Scan(const ScanRequest& req, int32_t limit,
              std::vector<std::pair<std::string, Value>>& out_kvs,
              std::string* status_out,
              std::vector<std::string>* contributing_tasks = nullptr) override;

private:
    WatzupProxyImpl* proxy_;
};

} // namespace watzdb

#endif // WATZDB_WATZUP_SQL_ENGINE_H
