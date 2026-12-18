CREATE TABLE t07(a INT)$$
CREATE PROCEDURE t07_proc VERSION 't07' {local function main() end}$$
SELECT comdb2_normalize_sql('SELECT a FROM t07 /* run 42 */');
SELECT comdb2_normalize_sql('SELECT a FROM t07 -- run 42');
SELECT comdb2_normalize_sql('SELECT a FROM t07 WHERE a IN /*c*/ (1,2,3,4)');
SELECT comdb2_normalize_sql('SELECT a FROM t07 WHERE a IN --c' || char(10) || '(1,2,3,4)');
SELECT comdb2_normalize_sql('SELECT a FROM t07 WHERE a IS /*c*/ NULL');
SELECT comdb2_normalize_sql('SELECT a FROM /*c*/ ''t07''');
put tunable 'alternate_normalize' 0
SELECT comdb2_normalize_sql('SELECT a FROM t07 /* run 42 */');
SELECT comdb2_normalize_sql('SELECT a FROM t07 -- run 42');
SELECT comdb2_normalize_sql('SELECT a FROM t07 WHERE a IN /*c*/ (1,2,3,4)');
SELECT comdb2_normalize_sql('SELECT a FROM t07 WHERE a IS /*c*/ NULL');
put tunable 'alternate_normalize' 1
SELECT a FROM t07 /* run 1 */
SELECT a FROM t07 /* run 2 */
SELECT a FROM t07 -- run 3
SELECT a FROM t07
SELECT normalized_sql FROM comdb2_fingerprints WHERE normalized_sql LIKE 'SELECT a FROM t07%' ORDER BY 1;
SELECT a FROM t07 WHERE a IN /*c*/ (1,2,3,4)
SELECT a FROM t07 WHERE a IN (5,6)
SELECT normalized_sql FROM comdb2_fingerprints WHERE normalized_sql LIKE 'SELECT a FROM t07 WHERE a IN%' ORDER BY 1;
EXEC /*+ RUNCOMDB2SQL t07hint */ PROCEDURE t07_proc(1, 2)
EXEC PROCEDURE t07_proc(3)
SELECT normalized_sql FROM comdb2_fingerprints WHERE normalized_sql LIKE 'EXEC%t07_proc%' ORDER BY 1;
DROP PROCEDURE t07_proc VERSION 't07';
DROP TABLE t07;
