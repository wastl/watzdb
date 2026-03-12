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

std::vector<SqlStatement> SqlParser::ParseMultiple(const std::string& sql) {
    std::vector<SqlStatement> results;
    std::string remaining = sql;
    size_t pos = 0;
    while (pos < remaining.size()) {
        size_t semi = remaining.find(';', pos);
        std::string part;
        if (semi == std::string::npos) {
            part = remaining.substr(pos);
            pos = remaining.size();
        } else {
            part = remaining.substr(pos, semi - pos);
            pos = semi + 1;
        }
        size_t start = part.find_first_not_of(" \t\n\r");
        if (start == std::string::npos) continue;
        size_t end = part.find_last_not_of(" \t\n\r");
        part = part.substr(start, end - start + 1);
        if (part.empty()) continue;
        results.push_back(Parse(part));
    }
    return results;
}

} // namespace sql
} // namespace watzdb
