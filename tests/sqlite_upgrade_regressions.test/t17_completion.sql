-- comdb2_completion offers comdb2's keywords, tables, columns and functions, and hides the sqlite_stat tables.
CREATE TABLE t17_ab(t17_abcd INT)$$
SELECT candidate FROM comdb2_completion('t17_') ORDER BY 1;
SELECT candidate FROM comdb2_completion('selectv') ORDER BY 1;
SELECT candidate FROM comdb2_completion('comdb2_vers') ORDER BY 1;
SELECT COUNT(*) AS n FROM comdb2_completion('sqlite_stat');
