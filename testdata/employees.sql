-- Table: employees
-- Stores employee records with auto-generated primary keys via a sequence.

CREATE SEQUENCE employees_id_seq START WITH 1 INCREMENT BY 1;

CREATE TABLE employees (
    id      INT64 PRIMARY KEY DEFAULT NEXTVAL(employees_id_seq),
    name    TEXT,
    dept    TEXT,
    salary  INT64,
    active  BOOLEAN
);
