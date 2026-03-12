CREATE TABLE users (id INT64 PRIMARY KEY, first_name TEXT, last_name TEXT, age INT32, active BOOLEAN);

INSERT INTO users (id, first_name, last_name, age, active) VALUES (1, 'Max', 'Mustermann', 52, true);
INSERT INTO users (id, first_name, last_name, age, active) VALUES (2, 'Otto', 'Friesen', 42, false);
INSERT INTO users (id, first_name, last_name, age, active) VALUES (3, 'Alice', 'Musterfrau', 47, true);