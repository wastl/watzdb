// @file parser.y
// @brief bisonc++ grammar definition for the WatzDB SQL parser.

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
    watzdb::sql::SelectItem*               select_item;
    watzdb::sql::ColumnDefinition*         col_def;
    watzdb::sql::OrderByClause*            order_by;
    watzdb::sql::GroupByClause*            group_by;
    std::vector<std::string>*              str_list;
    std::vector<watzdb::sql::ColumnDefinition>* col_list;
    std::vector<watzdb::Value>*            val_list;
    std::vector<watzdb::sql::SelectItem>*  item_list;
    watzdb::Value*                         val;
    int                                    type_val;
    int64_t                                int_val;
}

%token <str>  IDENTIFIER NUMBER STRING QUALIFIED_IDENTIFIER
%token        SELECT FROM WHERE INSERT INTO VALUES CREATE TABLE
%token        T_INT64 T_INT32 T_DOUBLE T_BOOLEAN T_TEXT
%token        T_TRUE T_FALSE
%token        PRIMARY KEY
%token        JOIN T_ON INNER LEFT RIGHT OUTER
%token        SEQUENCE NEXTVAL START INCREMENT BY FOR DEFAULT WITH AS
%token        ORDER GROUP LIMIT ASC DESC
%token        NOT LIKE REGEXP POW
%token        COUNT AVG FIRST LAST SUM T_MIN T_MAX
%token        SUBSTR CONCAT STRFMT UPPER LOWER LENGTH TRIM

%type <stmt>        statement create_sequence_stmt
%type <create_stmt> create_table_stmt
%type <insert_stmt> insert_stmt
%type <select_stmt> select_stmt opt_where
%type <expr>        condition expr_atom
%type <col_def>     column_definition
%type <col_list>    column_definitions
%type <str_list>    identifier_list qualified_identifier_list order_by_list group_by_list
%type <val_list>    value_list
%type <val>         value literal
%type <type_val>    type join_type agg_type
%type <select_item> select_item
%type <item_list>   select_item_list
%type <int_val>     opt_limit_clause
%type <str>         opt_alias order_dir
%type <group_by>    opt_group_by
%type <order_by>    opt_order_by

%left OR AND
%left '=' NEQ '>' GTE '<' LTE
%left '|'
%left '&'
%left '^'
%left '+' '-'
%left '*' '/' '%'
%right UMINUS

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
|   create_sequence_stmt
    {
        $$ = new watzdb::sql::SqlStatement();
        $$->set_allocated_create_sequence(
            static_cast<watzdb::sql::CreateSequenceStatement*>($1->release_create_sequence()));
        delete $1;
    }
;

create_sequence_stmt:
    CREATE SEQUENCE IDENTIFIER
    {
        $$ = new watzdb::sql::SqlStatement();
        auto* s = new watzdb::sql::CreateSequenceStatement();
        s->set_sequence_name(*$3);
        s->set_start(1);
        s->set_increment(1);
        $$->set_allocated_create_sequence(s);
        delete $3;
    }
|   CREATE SEQUENCE IDENTIFIER START WITH NUMBER
    {
        $$ = new watzdb::sql::SqlStatement();
        auto* s = new watzdb::sql::CreateSequenceStatement();
        s->set_sequence_name(*$3);
        s->set_start(std::stoll(*$6));
        s->set_increment(1);
        $$->set_allocated_create_sequence(s);
        delete $3; delete $6;
    }
|   CREATE SEQUENCE IDENTIFIER START WITH NUMBER INCREMENT BY NUMBER
    {
        $$ = new watzdb::sql::SqlStatement();
        auto* s = new watzdb::sql::CreateSequenceStatement();
        s->set_sequence_name(*$3);
        s->set_start(std::stoll(*$6));
        s->set_increment(std::stoll(*$9));
        $$->set_allocated_create_sequence(s);
        delete $3; delete $6; delete $9;
    }
;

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
|   IDENTIFIER type PRIMARY KEY DEFAULT NEXTVAL '(' IDENTIFIER ')'
    {
        $$ = new watzdb::sql::ColumnDefinition();
        $$->set_name(*$1);
        $$->set_type(static_cast<watzdb::Value::ContentType>($2));
        $$->set_is_primary_key(true);
        $$->set_sequence_name(*$8);
        delete $1; delete $8;
    }
;

type:
    T_INT64   { $$ = watzdb::Value::INT64; }
|   T_INT32   { $$ = watzdb::Value::INT32; }
|   T_DOUBLE  { $$ = watzdb::Value::DOUBLE; }
|   T_BOOLEAN { $$ = watzdb::Value::BOOLEAN; }
|   T_TEXT    { $$ = watzdb::Value::TEXT; }
;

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

// -----------------------------------------------------------------------
// SELECT statement with optional ORDER BY, GROUP BY, LIMIT
// -----------------------------------------------------------------------

select_stmt:
    SELECT select_item_list FROM IDENTIFIER opt_where opt_group_by opt_order_by opt_limit_clause
    {
        $$ = $5 ? $5 : new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& item : *$2) *$$->add_select_items() = std::move(item);
        // Also populate legacy columns field for backward compat
        for (const auto& item : $$->select_items()) {
            if (item.has_column()) $$->add_columns(item.column());
        }
        if ($$->select_items_size() == 1 && $$->select_items(0).has_column()
            && $$->select_items(0).column() == "*") {
            $$->clear_columns();
            $$->add_columns("*");
        }
        if ($6) { *$$->mutable_group_by() = *$6; delete $6; }
        if ($7) { *$$->mutable_order_by() = *$7; delete $7; }
        if ($8 >= 0) { $$->set_limit($8); $$->set_has_limit(true); }
        delete $4; delete $2;
    }
|   SELECT select_item_list FROM IDENTIFIER join_type JOIN IDENTIFIER T_ON QUALIFIED_IDENTIFIER '=' QUALIFIED_IDENTIFIER opt_where opt_order_by opt_limit_clause
    {
        $$ = $12 ? $12 : new watzdb::sql::SelectStatement();
        $$->set_table_name(*$4);
        for (auto& item : *$2) *$$->add_select_items() = std::move(item);
        for (const auto& item : $$->select_items()) {
            if (item.has_column()) $$->add_columns(item.column());
        }
        auto* jc = $$->mutable_join_clause();
        jc->set_join_type(static_cast<watzdb::sql::JoinClause::JoinType>($5));
        jc->set_table_name(*$7);
        jc->set_left_column(*$9);
        jc->set_right_column(*$11);
        if ($13) { *$$->mutable_order_by() = *$13; delete $13; }
        if ($14 >= 0) { $$->set_limit($14); $$->set_has_limit(true); }
        delete $4; delete $2; delete $7; delete $9; delete $11;
    }
;

opt_where:
    /* empty */ { $$ = nullptr; }
|   WHERE condition
    {
        $$ = new watzdb::sql::SelectStatement();
        $$->set_allocated_where_clause($2);
    }
;

opt_group_by:
    /* empty */ { $$ = nullptr; }
|   GROUP BY group_by_list
    {
        $$ = new watzdb::sql::GroupByClause();
        for (auto& c : *$3) $$->add_columns(c);
        delete $3;
    }
;

opt_order_by:
    /* empty */ { $$ = nullptr; }
|   ORDER BY order_by_list
    {
        $$ = new watzdb::sql::OrderByClause();
        // order_by_list is pairs encoded as "col:asc" or "col:desc"
        for (auto& s : *$3) {
            auto* item = $$->add_items();
            auto pos = s.rfind(':');
            if (pos != std::string::npos) {
                item->set_column(s.substr(0, pos));
                item->set_descending(s.substr(pos+1) == "desc");
            } else {
                item->set_column(s);
                item->set_descending(false);
            }
        }
        delete $3;
    }
;

opt_limit_clause:
    /* empty */ { $$ = -1; }
|   LIMIT NUMBER
    {
        $$ = std::stoll(*$2);
        delete $2;
    }
;

order_by_list:
    IDENTIFIER order_dir
    {
        $$ = new std::vector<std::string>();
        $$->push_back(*$1 + ":" + *$2);
        delete $1; delete $2;
    }
|   QUALIFIED_IDENTIFIER order_dir
    {
        $$ = new std::vector<std::string>();
        $$->push_back(*$1 + ":" + *$2);
        delete $1; delete $2;
    }
|   order_by_list ',' IDENTIFIER order_dir
    {
        $1->push_back(*$3 + ":" + *$4);
        $$ = $1;
        delete $3; delete $4;
    }
|   order_by_list ',' QUALIFIED_IDENTIFIER order_dir
    {
        $1->push_back(*$3 + ":" + *$4);
        $$ = $1;
        delete $3; delete $4;
    }
;

order_dir:
    /* empty */ { $$ = new std::string("asc"); }
|   ASC         { $$ = new std::string("asc"); }
|   DESC        { $$ = new std::string("desc"); }
;

group_by_list:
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
|   group_by_list ',' IDENTIFIER
    {
        $1->push_back(*$3);
        $$ = $1;
        delete $3;
    }
|   group_by_list ',' QUALIFIED_IDENTIFIER
    {
        $1->push_back(*$3);
        $$ = $1;
        delete $3;
    }
;

// -----------------------------------------------------------------------
// Select item list
// -----------------------------------------------------------------------

select_item_list:
    '*'
    {
        $$ = new std::vector<watzdb::sql::SelectItem>();
        watzdb::sql::SelectItem item;
        item.set_column("*");
        $$->push_back(std::move(item));
    }
|   select_item
    {
        $$ = new std::vector<watzdb::sql::SelectItem>();
        $$->push_back(std::move(*$1));
        delete $1;
    }
|   select_item_list ',' select_item
    {
        $1->push_back(std::move(*$3));
        $$ = $1;
        delete $3;
    }
;

opt_alias:
    /* empty */         { $$ = new std::string(""); }
|   AS IDENTIFIER       { $$ = $2; }
|   AS STRING           { $$ = $2; }
;

select_item:
    IDENTIFIER opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        $$->set_column(*$1);
        if (!$2->empty()) $$->set_alias(*$2);
        delete $1; delete $2;
    }
|   QUALIFIED_IDENTIFIER opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        $$->set_column(*$1);
        if (!$2->empty()) $$->set_alias(*$2);
        delete $1; delete $2;
    }
|   agg_type '(' '*' ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* agg = $$->mutable_aggregate();
        agg->set_agg_type(static_cast<watzdb::sql::AggregateFunction::AggType>($1));
        agg->set_column("*");
        if (!$5->empty()) $$->set_alias(*$5);
        delete $5;
    }
|   agg_type '(' IDENTIFIER ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* agg = $$->mutable_aggregate();
        agg->set_agg_type(static_cast<watzdb::sql::AggregateFunction::AggType>($1));
        agg->set_column(*$3);
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   agg_type '(' QUALIFIED_IDENTIFIER ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* agg = $$->mutable_aggregate();
        agg->set_agg_type(static_cast<watzdb::sql::AggregateFunction::AggType>($1));
        agg->set_column(*$3);
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   SUBSTR '(' expr_atom ',' expr_atom ',' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("substr");
        *fc->add_arguments() = *$3;
        *fc->add_arguments() = *$5;
        *fc->add_arguments() = *$7;
        if (!$9->empty()) $$->set_alias(*$9);
        delete $3; delete $5; delete $7; delete $9;
    }
|   CONCAT '(' expr_atom ',' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("concat");
        *fc->add_arguments() = *$3;
        *fc->add_arguments() = *$5;
        if (!$7->empty()) $$->set_alias(*$7);
        delete $3; delete $5; delete $7;
    }
|   UPPER '(' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("upper");
        *fc->add_arguments() = *$3;
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   LOWER '(' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("lower");
        *fc->add_arguments() = *$3;
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   LENGTH '(' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("length");
        *fc->add_arguments() = *$3;
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   TRIM '(' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("trim");
        *fc->add_arguments() = *$3;
        if (!$5->empty()) $$->set_alias(*$5);
        delete $3; delete $5;
    }
|   STRFMT '(' STRING ',' expr_atom ')' opt_alias
    {
        $$ = new watzdb::sql::SelectItem();
        auto* fc = $$->mutable_function_call();
        fc->set_function_name("strfmt");
        watzdb::sql::Expression fmt_expr;
        fmt_expr.mutable_literal()->set_content(*$3);
        fmt_expr.mutable_literal()->set_content_type(watzdb::Value::TEXT);
        *fc->add_arguments() = fmt_expr;
        *fc->add_arguments() = *$5;
        if (!$7->empty()) $$->set_alias(*$7);
        delete $3; delete $5; delete $7;
    }
;

agg_type:
    COUNT   { $$ = watzdb::sql::AggregateFunction::COUNT; }
|   AVG     { $$ = watzdb::sql::AggregateFunction::AVG; }
|   FIRST   { $$ = watzdb::sql::AggregateFunction::FIRST; }
|   LAST    { $$ = watzdb::sql::AggregateFunction::LAST; }
|   SUM     { $$ = watzdb::sql::AggregateFunction::SUM; }
|   T_MIN   { $$ = watzdb::sql::AggregateFunction::MIN; }
|   T_MAX   { $$ = watzdb::sql::AggregateFunction::MAX; }
;

// -----------------------------------------------------------------------
// Expression atoms (for use in arithmetic/function args)
// -----------------------------------------------------------------------

expr_atom:
    IDENTIFIER
    {
        $$ = new watzdb::sql::Expression();
        $$->set_column_name(*$1);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER
    {
        $$ = new watzdb::sql::Expression();
        $$->set_column_name(*$1);
        delete $1;
    }
|   NUMBER
    {
        $$ = new watzdb::sql::Expression();
        $$->mutable_literal()->set_content(*$1);
        $$->mutable_literal()->set_content_type(watzdb::Value::INT32);
        delete $1;
    }
|   STRING
    {
        $$ = new watzdb::sql::Expression();
        $$->mutable_literal()->set_content(*$1);
        $$->mutable_literal()->set_content_type(watzdb::Value::TEXT);
        delete $1;
    }
;

join_type:
    INNER           { $$ = watzdb::sql::JoinClause::INNER; }
|   LEFT            { $$ = watzdb::sql::JoinClause::LEFT; }
|   LEFT OUTER      { $$ = watzdb::sql::JoinClause::LEFT; }
|   RIGHT           { $$ = watzdb::sql::JoinClause::RIGHT; }
|   RIGHT OUTER     { $$ = watzdb::sql::JoinClause::RIGHT; }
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

// -----------------------------------------------------------------------
// WHERE condition
// -----------------------------------------------------------------------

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
|   QUALIFIED_IDENTIFIER NEQ literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::NEQ);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER '>' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::GT);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER GTE literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::GTE);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER '<' literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::LT);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   QUALIFIED_IDENTIFIER LTE literal
    {
        $$ = new watzdb::sql::Expression();
        auto* binary = $$->mutable_binary_op();
        binary->set_op(watzdb::sql::BinaryExpression::LTE);
        binary->mutable_left()->set_column_name(*$1);
        binary->mutable_right()->set_allocated_literal($3);
        delete $1;
    }
|   IDENTIFIER LIKE STRING
    {
        $$ = new watzdb::sql::Expression();
        auto* rx = $$->mutable_regex_op();
        rx->set_column(*$1);
        rx->set_pattern(*$3);
        rx->set_negated(false);
        delete $1; delete $3;
    }
|   IDENTIFIER NOT LIKE STRING
    {
        $$ = new watzdb::sql::Expression();
        auto* rx = $$->mutable_regex_op();
        rx->set_column(*$1);
        rx->set_pattern(*$4);
        rx->set_negated(true);
        delete $1; delete $4;
    }
|   IDENTIFIER REGEXP STRING
    {
        $$ = new watzdb::sql::Expression();
        auto* rx = $$->mutable_regex_op();
        rx->set_column(*$1);
        rx->set_pattern(*$3);
        rx->set_negated(false);
        delete $1; delete $3;
    }
|   IDENTIFIER NOT REGEXP STRING
    {
        $$ = new watzdb::sql::Expression();
        auto* rx = $$->mutable_regex_op();
        rx->set_column(*$1);
        rx->set_pattern(*$4);
        rx->set_negated(true);
        delete $1; delete $4;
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
