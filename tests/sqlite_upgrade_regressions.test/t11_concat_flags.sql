CREATE TABLE t11_src(a CSTRING(20), b CSTRING(20))$$
CREATE TABLE t11(a CSTRING(20), b CSTRING(20))$$
CREATE INDEX t11_ab ON t11(CAST(a||b AS CSTRING(40)));
INSERT INTO t11_src VALUES('abc', 'def'), ('ghi', 'jkl');
-- The column list reorders the values, so each one is shallow-copied into the
-- new row before the index expression concatenates it.
INSERT INTO t11(b, a) SELECT a, b FROM t11_src;
SELECT a, b FROM t11 ORDER BY a;
DROP TABLE t11;
DROP TABLE t11_src;
