/**
 * @file SqlParser.cc
 * @brief SQL parser implementation using the bisonc++/flexc++ generated parser.
 */
#include "SqlParser.h"
#include "Parser.h"
#include "Parser.ih"
#include <sstream>

namespace watzdb {
namespace sql {

SqlStatement SqlParser::Parse(const std::string& sql) {
    std::istringstream iss(sql);
    watzdb_sql::Parser parser(iss);
    parser.parse();
    if (parser.d_result) {
        SqlStatement stmt = std::move(*parser.d_result);
        delete parser.d_result;
        parser.d_result = nullptr;
        return stmt;
    }
    return SqlStatement{};
}

} // namespace sql
} // namespace watzdb
