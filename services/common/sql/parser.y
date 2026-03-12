// @file parser.y
// @brief bisonc++ grammar definition for the WatzDB SQL parser.
//
// Defines the grammar for a subset of SQL supporting:
// - CREATE TABLE with typed columns and PRIMARY KEY designation
// - INSERT INTO ... VALUES
// - SELECT ... FROM ... [WHERE condition]
//
// The grammar produces proto AST structures defined in sql.proto.
// Operator precedence follows standard SQL conventions.

%filenames Parser
%namespace watzdb_sql
%scanner SqlScanner
%baseclass-preinclude "sql_parser_includes.h"

%union {
    std::string*                            str;
    watzdb::sql::SqlStatement*              stmt;
    watzdb::sql::CreateTableStatement*      create_stmt;
    watzdb::sql::InsertStatement*           insert_stmt;
    watzdb::sql::SelectStatement*           select_stmt;
    watzdb::sql::Expression*               expr;
    watzdb::sql::ColumnDefinition*         col_def;
    std::vector<std::string>*              str_list;
    std::vector<watzdb::sql::ColumnDefinition>* col_list;
    std::vector<watzdb::Value>*            val_list;
    watzdb::Value*                         val;
    int                                    type_val;
}

%token <str>  IDENTIFIER NUMBER STRING QUALIFIED_IDENTIFIER
%token        SELECT FROM WHERE INSERT INTO VALUES CREATE TABLE
%token        T_INT64 T_INT32 T_DOUBLE T_BOOLEAN T_TEXT
%token        T_TRUE T_FALSE
%token        PRIMARY KEY
%token        JOIN T_ON INNER LEFT RIGHT OUTER

%type <stmt>        statement
%type <create_stmt> create_table_stmt
%type <insert_stmt> insert_stmt
%type <select_stmt> select_stmt
%type <expr>        condition
%type <col_def>     column_definition
%type <col_list>    column_definitions
%type <str_list>    identifier_list select_list qualified_select_list qualified_identifier_list
%type <val_list>    value_list
%type <val>         value literal
%type <type_val>    type join_type

%left OR AND
%left '=' NEQ '>' GTE '<' LTE

%%

sql:
    statement
    {
        d_result = $1;
    }
;

statement:
    create_table_stmt
    {
        $$ = new watzdb::sql::SqlStatement();
        $$->set_allocated_create_table($1);
    }
|   insert_stmt
    {
        $$ = new watzdb::sql::SqlStatement();
        $$->set_allocated_insert($1);
    }
|   select_stmt
    {
        $$ = new watzdb::sql::SqlStatement();
        $$->set_allocated_select($1);
    }
;

// CREATE TABLE <name> ( <column_definitions> )
create_table_stmt:
    CREATE TABLE IDENTIFIER '(' column_definitions ')'
    {
        $$ = new watzdb::sql::CreateTableStatement();
        $$->set_table_name(*$3);
        for (auto& col : *$5) {
            *$$->add_columns() = std::move(col);
        }
        delete $3;
        delete $5;
    }
;

column_definitions:
    column_definition
    {
        $$ = new std::vector<watzdb::sql::ColumnDefinition>();
        $$->push_back(std::move(*$1));
        delete $1;
    }
|   column_definitions ',' column_definition
    {
        $1->push_back(std::move(*$3));
        $$ = $1;
        delete $3;
    }
;

column_definition:
    IDENTIFIER type
    {
        $$ = new watzdb::sql::ColumnDefinition();
        $$->set_name(*$1);
        $$->set_type(static_cast<watzdb::Value::ContentType>($2));
        delete $1;
    }
|   IDENTIFIER type PRIMARY KEY
    {
        $$ = new watzdb::sql::ColumnDefinition();
        $$->set_name(*$1);
        $$->set_type(static_cast<watzdb::Value::ContentType>($2));
        $$->set_is_primary_key(true);
        delete $1;
    }
;

// SQL column type keywords mapped to Value::ContentType enum values.
type:
    T_INT64   { $$ = watzdb::Value::INT64; }
|   T_INT32   { $$ = watzdb::Value::INT32; }
|   T_DOUBLE  { $$ = watzdb::Value::DOUBLE; }
|   T_BOOLEAN { $$ = watzdb::Value::BOOLEAN; }
|   T_TEXT    { $$ = watzdb::Value::TEXT; }
;

// INSERT INTO <table> ( <columns> ) VALUES ( <values> )
insert_stmt:
    INSERT INTO IDENTIFIER '(' identifier_list ')' VALUES '(' value_list ')'
    {
        $$ = new watzdb::sql::InsertStatement();
        $$->set_table_name(*$3);
        for (auto& col : *$5) $$->add_columns(col);
        for (auto& val : *$9) *$$->add_values() = std::move(val);
        delete $3;
        delete $5;
        delete $9;
    }
;

identifier_list:
    IDENTIFIER
    {
        $$ = new std::vector<std::string>();
        $$->push_back(*$1);
        delete $1;
    }
|   identifier_list ',' IDENTIFIER
    {
        $1->push_back(*$3);
        $$ = $1;
        delete $3;
    }
;

value_list:
    value
    {
        $$ = new std::vector<watzdb::Value>();
        $$->push_back(std::move(*$1));
        delete $1;
    }
|   value_list ',' value
    {
        $1->push_back(std::move(*$3));
        $$ = $1;
        delete $3;
    }
;

value:
    NUMBER
    {
        $$ = new watzdb::Value();
        $$->set_content(*$1);
        // Type will be resolved against schema during execution
        $$->set_content_type(watzdb::Value::INT32);
        delete $1;
    }
|   STRING
    {
        $$ = new watzdb::Value();
        $$->set_content(*$1);
        $$->set_content_type(watzdb::Value::TEXT);
        delete $1;
    }
|   T_TRUE
    {
        $$ = new watzdb::Value();
        $$->set_content("true");
        $$->set_content_type(watzdb::Value::BOOLEAN);
    }
|   T_FALSE
    {
        $$ = new watzdb::Value();
        $$->set_content("false");
        $$->set_content_type(watzdb::Value::BOOLEAN);
    }
;

// SELECT <columns> FROM <table> [JOIN ...] [WHERE <condition>]
select_stmt:
    SELECT qualified_select_list FROM IDENTIFIER
    {
        $$ = new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& col : *$2) $$->add_columns(col);
        delete $4;
        delete $2;
    }
|   SELECT qualified_select_list FROM IDENTIFIER WHERE condition
    {
        $$ = new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& col : *$2) $$->add_columns(col);
        $$->set_allocated_where_clause($6);
        delete $4;
        delete $2;
    }
|   SELECT qualified_select_list FROM IDENTIFIER join_type JOIN IDENTIFIER T_ON QUALIFIED_IDENTIFIER '=' QUALIFIED_IDENTIFIER
    {
        $$ = new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& col : *$2) $$->add_columns(col);
        auto* jc = $$->mutable_join_clause();
        jc->set_join_type(static_cast<watzdb::sql::JoinClause::JoinType>($5));
        jc->set_table_name(*$7);
        jc->set_left_column(*$9);
        jc->set_right_column(*$11);
        delete $4; delete $2; delete $7; delete $9; delete $11;
    }
|   SELECT qualified_select_list FROM IDENTIFIER join_type JOIN IDENTIFIER T_ON QUALIFIED_IDENTIFIER '=' QUALIFIED_IDENTIFIER WHERE condition
    {
        $$ = new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& col : *$2) $$->add_columns(col);
        auto* jc = $$->mutable_join_clause();
        jc->set_join_type(static_cast<watzdb::sql::JoinClause::JoinType>($5));
        jc->set_table_name(*$7);
        jc->set_left_column(*$9);
        jc->set_right_column(*$11);
        $$->set_allocated_where_clause($13);
        delete $4; delete $2; delete $7; delete $9; delete $11;
    }
;

join_type:
    INNER           { $$ = watzdb::sql::JoinClause::INNER; }
|   LEFT            { $$ = watzdb::sql::JoinClause::LEFT; }
|   LEFT OUTER      { $$ = watzdb::sql::JoinClause::LEFT; }
|   RIGHT           { $$ = watzdb::sql::JoinClause::RIGHT; }
|   RIGHT OUTER     { $$ = watzdb::sql::JoinClause::RIGHT; }
;

select_list:
    '*'
    {
        $$ = new std::vector<std::string>();
        $$->push_back("*");
    }
|   identifier_list { $$ = $1; }
;

qualified_select_list:
    '*'
    {
        $$ = new std::vector<std::string>();
        $$->push_back("*");
    }
|   qualified_identifier_list { $$ = $1; }
;

qualified_identifier_list:
    IDENTIFIER
    {
        $$ = new std::vector<std::string>();
        $$->push_back(*$1);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER
    {
        $$ = new std::vector<std::string>();
        $$->push_back(*$1);
        delete $1;
    }
|   qualified_identifier_list ',' IDENTIFIER
    {
        $1->push_back(*$3);
        $$ = $1;
        delete $3;
    }
|   qualified_identifier_list ',' QUALIFIED_IDENTIFIER
    {
        $1->push_back(*$3);
        $$ = $1;
        delete $3;
    }
;

// WHERE condition: supports equality and comparison operators.
// Compound conditions with AND/OR are supported.
condition:
    QUALIFIED_IDENTIFIER '=' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::EQ);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER '=' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::EQ);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER NEQ literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::NEQ);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER '>' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::GT);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER GTE literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::GTE);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER '<' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::LT);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER LTE literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::LTE);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   condition AND condition
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::AND);
        binary->set_allocated_left($1);
        binary->set_allocated_right($3);
    }
|   condition OR condition
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::OR);
        binary->set_allocated_left($1);
        binary->set_allocated_right($3);
    }
|   '(' condition ')'
    {
        $$ = $2;
    }
;

literal:
    NUMBER
    {
        $$ = new watzdb::Value();
        $$->set_content(*$1);
        $$->set_content_type(watzdb::Value::INT32);
        delete $1;
    }
|   STRING
    {
        $$ = new watzdb::Value();
        $$->set_content(*$1);
        $$->set_content_type(watzdb::Value::TEXT);
        delete $1;
    }
|   T_TRUE
    {
        $$ = new watzdb::Value();
        $$->set_content("true");
        $$->set_content_type(watzdb::Value::BOOLEAN);
    }
|   T_FALSE
    {
        $$ = new watzdb::Value();
        $$->set_content("false");
        $$->set_content_type(watzdb::Value::BOOLEAN);
    }
;
