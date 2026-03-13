/**
 * @file SqlParser.cc
 * @brief SQL parser implementation using the bisonc++/flexc++ generated parser.
 */
#include "SqlParser.h"
#include "Parser.h"
#include "Parser.ih"
#include <sstream>
#include <regex>
#include <algorithm>
#include <cctype>
#include <map>

namespace watzdb {
namespace sql {

static std::string ToLower(const std::string& s) {
    std::string r = s;
    std::transform(r.begin(), r.end(), r.begin(), ::tolower);
    return r;
}

// Try to parse CREATE SEQUENCE statement without the LR parser.
// Syntax: CREATE SEQUENCE <name> [START WITH <n>] [INCREMENT BY <n>]
static bool TryParseCreateSequence(const std::string& sql, SqlStatement& out) {
    static const std::regex re(
        R"(^\s*CREATE\s+SEQUENCE\s+(\w+)(?:\s+START\s+WITH\s+(\d+))?(?:\s+INCREMENT\s+BY\s+(\d+))?\s*$)",
        std::regex::icase);
    std::smatch m;
    if (!std::regex_match(sql, m, re)) return false;
    auto* s = out.mutable_create_sequence();
    s->set_sequence_name(m[1].str());
    s->set_start(m[2].matched ? std::stoll(m[2].str()) : 1LL);
    s->set_increment(m[3].matched ? std::stoll(m[3].str()) : 1LL);
    return true;
}

// Rewrite CREATE TABLE SQL: strip DEFAULT NEXTVAL(...) from column defs,
// record the sequence_name in a map of col_name -> sequence_name.
static std::string StripNextval(const std::string& sql,
                                std::map<std::string, std::string>& seq_map) {
    // Match: <col> <type> PRIMARY KEY DEFAULT NEXTVAL ( <seq> )
    static const std::regex col_re(
        R"((\w+)\s+\w+\s+PRIMARY\s+KEY\s+DEFAULT\s+NEXTVAL\s*\(\s*(\w+)\s*\))",
        std::regex::icase);
    std::sregex_iterator it(sql.begin(), sql.end(), col_re);
    std::sregex_iterator end;
    for (; it != end; ++it) {
        const std::smatch& m = *it;
        seq_map[m[1].str()] = m[2].str();
    }
    // Remove DEFAULT NEXTVAL(...) parts so the LR parser can handle the rest
    std::string result = std::regex_replace(sql,
        std::regex(R"(\s+DEFAULT\s+NEXTVAL\s*\(\s*\w+\s*\))", std::regex::icase), "");
    return result;
}

SqlStatement SqlParser::Parse(const std::string& sql) {
    // Pre-parse: CREATE SEQUENCE
    {
        SqlStatement out;
        if (TryParseCreateSequence(sql, out)) return out;
    }

    // Pre-process: strip DEFAULT NEXTVAL(...) and remember sequence mappings
    std::map<std::string, std::string> seq_map;
    std::string rewritten = StripNextval(sql, seq_map);

    std::istringstream iss(rewritten);
    watzdb_sql::Parser parser(iss);
    parser.parse();
    SqlStatement stmt;
    if (parser.d_result) {
        stmt = std::move(*parser.d_result);
        delete parser.d_result;
        parser.d_result = nullptr;
    }

    // Patch sequence_name into column definitions
    if (!seq_map.empty() && stmt.has_create_table()) {
        auto* ct = stmt.mutable_create_table();
        for (int i = 0; i < ct->columns_size(); ++i) {
            auto* col = ct->mutable_columns(i);
            auto jt = seq_map.find(col->name());
            if (jt != seq_map.end()) {
                col->set_sequence_name(jt->second);
            }
        }
    }
    return stmt;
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
