-- A subquery column takes SMALL affinity from a 4-byte float column in its
-- first arm. A later blob arm leaves that affinity in place; a later text arm
-- widens it to BLOB. Either way, equal blobs and equal strings must compare
-- equal, and neither may compare equal to a number.
CREATE TABLE t18 { schema { int id float f } }$$
INSERT INTO t18 VALUES(1, 0.1);
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10) WHERE c = x'616263' ORDER BY id;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10) WHERE c IN (x'616263', x'00') ORDER BY id;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10) WHERE c <> x'616263' ORDER BY id;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10) WHERE c = 0.1 ORDER BY id;
SELECT typeof(c) AS t, count(*) AS n FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10) GROUP BY c ORDER BY t;
SELECT typeof(c) AS t FROM (SELECT DISTINCT c FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, x'616263' UNION ALL SELECT 3, x'616263' LIMIT 10)) ORDER BY t;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, 'abc' UNION ALL SELECT 3, 'abc' LIMIT 10) WHERE c = 'abc' ORDER BY id;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, 'abc' UNION ALL SELECT 3, 'abc' LIMIT 10) WHERE c IN ('abc', 'xyz') ORDER BY id;
SELECT id FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, 'abc' UNION ALL SELECT 3, 'abc' LIMIT 10) WHERE c <> 'abc' ORDER BY id;
SELECT typeof(c) AS t, count(*) AS n FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, 'abc' UNION ALL SELECT 3, 'abc' LIMIT 10) GROUP BY c ORDER BY t;
SELECT typeof(c) AS t FROM (SELECT DISTINCT c FROM (SELECT id, f AS c FROM t18 UNION ALL SELECT 2, 'abc' UNION ALL SELECT 3, 'abc' LIMIT 10)) ORDER BY t;
DROP TABLE t18;
