-- sqlite_filestat() reports on SQLite's pager, which comdb2 tables don't have,
-- so comdb2 doesn't register it.
SELECT sqlite_filestat('main');
SELECT 1;
