CREATE TABLE t06(returning INT, nulls INT, first INT, last INT, materialized INT, generated INT)$$
INSERT INTO t06(returning, nulls, first, last, materialized, generated) VALUES(1, 2, 3, 4, 5, 6);
SELECT returning, nulls, first, last, materialized, generated FROM t06;
SELECT returning AS returning FROM t06 AS returning WHERE returning.returning = 1;
SELECT returning returning FROM t06 returning;
SELECT nulls FROM t06 ORDER BY nulls NULLS FIRST;
SELECT first, last FROM t06 ORDER BY first NULLS LAST, last;
SELECT 1 nulls, 2 AS first, 3 last, 4 materialized;
WITH materialized AS (SELECT last FROM t06) SELECT last FROM materialized;
INSERT INTO t06(returning) VALUES(7) RETURNING returning;
UPDATE t06 SET returning = 8 RETURNING returning;
DELETE FROM t06 RETURNING returning;
SELECT returning FROM t06 ORDER BY returning;
CREATE TABLE returning(a INT)$$
INSERT INTO returning VALUES(9);
SELECT a FROM returning;
DROP TABLE returning;
DROP TABLE t06;
