-- Table: orders
-- Stores order records with auto-generated primary keys via a sequence.

CREATE SEQUENCE orders_id_seq START WITH 1000 INCREMENT BY 1;

CREATE TABLE orders (
    order_id    INT64 PRIMARY KEY DEFAULT NEXTVAL(orders_id_seq),
    customer    TEXT,
    product     TEXT,
    quantity    INT32,
    price       DOUBLE,
    shipped     BOOLEAN
);
