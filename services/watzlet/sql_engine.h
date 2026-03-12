/**
 * @file sql_engine.h
 * @brief Watzlet SQL engine adapter header.
 *
 * Re-exports @ref watzdb::sql::SqlEngine for use in the watzlet service.
 * The watzlet uses only the static @c MatchesCondition method for
 * server-side condition pushdown during scan operations.
 */
#ifndef WATZDB_WATZLET_SQL_ENGINE_H
#define WATZDB_WATZLET_SQL_ENGINE_H

#include "services/common/sql/SqlEngine.h"

namespace watzdb {

/// @brief Alias for backward compatibility within the watzlet service.
using WatzletSqlEngine = sql::SqlEngine;

} // namespace watzdb

#endif // WATZDB_WATZLET_SQL_ENGINE_H
