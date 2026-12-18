CREATE TABLE t12(a INT, b INT)$$
CREATE INDEX t12_b ON t12(b) WHERE b=1;
-- No row matches the index's WHERE clause, so the index stays empty.
INSERT INTO t12 VALUES(123, 456);
ANALYZE t12;
SELECT stat FROM sqlite_stat1 WHERE tbl='t12';
SELECT COUNT(*) FROM sqlite_stat4 WHERE tbl='t12';
CREATE TABLE t12_full(a INT, b INT)$$
CREATE INDEX t12_full_b ON t12_full(b) WHERE b>10;
INSERT INTO t12_full SELECT value, value FROM generate_series(1, 200);
ANALYZE t12_full;
SELECT stat FROM sqlite_stat1 WHERE tbl='t12_full';
SELECT COUNT(*) FROM sqlite_stat4 WHERE tbl='t12_full';
DROP TABLE t12;
DROP TABLE t12_full;
