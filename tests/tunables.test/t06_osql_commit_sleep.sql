PUT TUNABLE mask_internal_tunables 0;
SELECT name, value, read_only FROM comdb2_tunables WHERE name = 'debug_sleep_before_osql_ops_ms';
PUT TUNABLE mask_internal_tunables 1;
