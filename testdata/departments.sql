-- Table: departments
-- Stores department records with auto-generated primary keys via a sequence.
-- Joins with employees on employees.dept = departments.name.

CREATE SEQUENCE departments_id_seq START WITH 1 INCREMENT BY 1;

CREATE TABLE departments (
    id        INT64 PRIMARY KEY DEFAULT NEXTVAL(departments_id_seq),
    name      TEXT,
    location  TEXT,
    budget    INT64,
    headcount INT64
);
