// @file lexer.l
// @brief flexc++ lexer definition for the WatzDB SQL parser.
//
// Tokenizes SQL input for use by the bisonc++ parser (Parser class).
// Recognizes SQL keywords (case-insensitive via explicit patterns),
// identifiers, numeric literals, string literals (single-quoted),
// and comparison operators.

%class-name SqlScanner
%filenames SqlScanner
%namespace watzdb_sql
%baseclass-preinclude "Parserbase.h"

%%

[ \t\n\r]+          // skip whitespace
';'                 // skip semicolons (statement terminators)

[sS][eE][lL][eE][cC][tT]           return Parser::SELECT;
[fF][rR][oO][mM]                    return Parser::FROM;
[wW][hH][eE][rR][eE]               return Parser::WHERE;
[iI][nN][sS][eE][rR][tT]           return Parser::INSERT;
[iI][nN][tT][oO]                   return Parser::INTO;
[vV][aA][lL][uU][eE][sS]           return Parser::VALUES;
[cC][rR][eE][aA][tT][eE]           return Parser::CREATE;
[tT][aA][bB][lL][eE]               return Parser::TABLE;
[iI][nN][tT]64                     return Parser::T_INT64;
[iI][nN][tT]32                     return Parser::T_INT32;
[dD][oO][uU][bB][lL][eE]           return Parser::T_DOUBLE;
[bB][oO][oO][lL][eE][aA][nN]       return Parser::T_BOOLEAN;
[tT][rR][uU][eE]                    return Parser::T_TRUE;
[fF][aA][lL][sS][eE]               return Parser::T_FALSE;
[tT][eE][xX][tT]                   return Parser::T_TEXT;
[aA][nN][dD]                       return Parser::AND;
[oO][rR]                           return Parser::OR;
[nN][oO][tT]                       return Parser::NOT;
[pP][rR][iI][mM][aA][rR][yY]       return Parser::PRIMARY;
[kK][eE][yY]                       return Parser::KEY;
[jJ][oO][iI][nN]                   return Parser::JOIN;
[oO][nN]                           return Parser::T_ON;
[iI][nN][nN][eE][rR]               return Parser::INNER;
[lL][eE][fF][tT]                   return Parser::LEFT;
[rR][iI][gG][hH][tT]               return Parser::RIGHT;
[oO][uU][tT][eE][rR]               return Parser::OUTER;
[sS][eE][qQ][uU][eE][nN][cC][eE]   return Parser::SEQUENCE;
[nN][eE][xX][tT][vV][aA][lL]       return Parser::NEXTVAL;
[sS][tT][aA][rR][tT]               return Parser::START;
[iI][nN][cC][rR][eE][mM][eE][nN][tT] return Parser::INCREMENT;
[bB][yY]                           return Parser::BY;
[fF][oO][rR]                       return Parser::FOR;
[oO][rR][dD][eE][rR]               return Parser::ORDER;
[gG][rR][oO][uU][pP]               return Parser::GROUP;
[lL][iI][mM][iI][tT]               return Parser::LIMIT;
[aA][sS][cC]                       return Parser::ASC;
[dD][eE][sS][cC]                   return Parser::DESC;
[lL][iI][kK][eE]                   return Parser::LIKE;
[rR][eE][gG][eE][xX][pP]           return Parser::REGEXP;
[cC][oO][uU][nN][tT]               return Parser::COUNT;
[aA][vV][gG]                       return Parser::AVG;
[fF][iI][rR][sS][tT]               return Parser::FIRST;
[lL][aA][sS][tT]                   return Parser::LAST;
[sS][uU][mM]                       return Parser::SUM;
[mM][iI][nN]                       return Parser::T_MIN;
[mM][aA][xX]                       return Parser::T_MAX;
[sS][uU][bB][sS][tT][rR]           return Parser::SUBSTR;
[cC][oO][nN][cC][aA][tT]           return Parser::CONCAT;
[sS][tT][rR][fF][mM][tT]           return Parser::STRFMT;
[uU][pP][pP][eE][rR]               return Parser::UPPER;
[lL][oO][wW][eE][rR]               return Parser::LOWER;
[lL][eE][nN][gG][tT][hH]           return Parser::LENGTH;
[tT][rR][iI][mM]                   return Parser::TRIM;

[a-zA-Z_][a-zA-Z0-9_]*\.[a-zA-Z_][a-zA-Z0-9_]*  {
    return Parser::QUALIFIED_IDENTIFIER;
}
[a-zA-Z_][a-zA-Z0-9_]*  {
    return Parser::IDENTIFIER;
}

[0-9]+(\.[0-9]+)?   {
    return Parser::NUMBER;
}

'[^']*'             {
    // Strip surrounding single quotes; setMatched updates matched()
    std::string s = matched();
    setMatched(s.substr(1, s.size() - 2));
    return Parser::STRING;
}

"!="                return Parser::NEQ;
">="                return Parser::GTE;
"<="                return Parser::LTE;
"**"                return Parser::POW;
.                   return matched()[0];
