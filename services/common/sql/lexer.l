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
[pP][rR][iI][mM][aA][rR][yY]       return Parser::PRIMARY;
[kK][eE][yY]                       return Parser::KEY;
[jJ][oO][iI][nN]                   return Parser::JOIN;
[oO][nN]                           return Parser::T_ON;
[iI][nN][nN][eE][rR]               return Parser::INNER;
[lL][eE][fF][tT]                   return Parser::LEFT;
[rR][iI][gG][hH][tT]               return Parser::RIGHT;
[oO][uU][tT][eE][rR]               return Parser::OUTER;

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
.                   return matched()[0];
