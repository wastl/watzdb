/**
 * @file SqlParser.h
 * @brief SQL parser interface for WatzDB.
 *
 * Provides a simple interface to parse SQL strings into proto AST structures
 * defined in sql.proto. The parser supports CREATE TABLE, INSERT INTO, and
 * SELECT statements.
 */
#ifndef WATZDB_SQL_PARSER_H
#define WATZDB_SQL_PARSER_H

#include <string>
#include "sql.pb.h"
#include "common.pb.h"

namespace watzdb {
namespace sql {

/**
 * @brief Parses SQL strings into proto AST structures.
 *
 * SqlParser converts a SQL string into a @ref SqlStatement proto message
 * representing the abstract syntax tree. Supported statements:
 * - CREATE TABLE
 * - INSERT INTO ... VALUES
 * - SELECT ... FROM ... [WHERE ...]
 */
class SqlParser {
public:
    /**
     * @brief Parse a SQL string into an SqlStatement AST.
     * @param sql The SQL string to parse.
     * @return An SqlStatement proto message. If parsing fails, the returned
     *         message will have no statement set.
     */
    static SqlStatement Parse(const std::string& sql);

    /**
     * @brief Parse multiple semicolon-separated SQL statements.
     * @param sql The SQL string containing one or more statements separated by ';'.
     * @return A vector of SqlStatement proto messages, one per statement.
     */
    static std::vector<SqlStatement> ParseMultiple(const std::string& sql);
};

} // namespace sql
} // namespace watzdb

#endif // WATZDB_SQL_PARSER_H
