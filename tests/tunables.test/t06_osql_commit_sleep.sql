# The reproduction hook is internal, but must remain dynamically configurable.
PUT TUNABLE mask_internal_tunables 0;
SELECT name, value, read_only FROM comdb2_tunables WHERE name = 'debug_sleep_before_osql_ops_ms';
PUT TUNABLE debug_sleep_before_osql_ops_ms 1;
SELECT value FROM comdb2_tunables WHERE name = 'debug_sleep_before_osql_ops_ms';
PUT TUNABLE debug_sleep_before_osql_ops_ms 0;
SELECT value FROM comdb2_tunables WHERE name = 'debug_sleep_before_osql_ops_ms';
PUT TUNABLE mask_internal_tunables 1;
