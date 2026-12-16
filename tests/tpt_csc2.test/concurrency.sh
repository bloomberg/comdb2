#!/usr/bin/env bash
# usage: concurrency.sh <build> <db>: parallel csc2 TPT creates racing csc2 alters
source "$(dirname "$0")/lib.sh"
echo "[concurrency]"
sql "CREATE TABLE cc_base {schema { int id } keys { \"PK\" = id }}" >/dev/null
pids=()
( for i in $(seq 15); do out=$(sql "ALTER TABLE cc_base {schema { int id int c$i null=yes } keys { \"PK\" = id }}") || echo "  alter c$i failed: $out"; done ) & pids+=($!)
for w in 1 2 3 4 5 6; do
  ( for i in $(seq 8); do
      out=$(sql "CREATE TABLE cc${w}_$i {schema { int id cstring ev[16] // x {
} keys { \"PK\" = id }} $T -- j { \"a\": 1 }") || echo "  create cc${w}_$i failed: $out"
    done ) & pids+=($!)
done
wait "${pids[@]}"
n=$(sql "select count(*) from comdb2_timepartitions where name like 'cc%'")
[[ $n == 48 ]] && ok cc_all_tpts || bad cc_all_tpts "$n of 48 partitioned tables"
c=$(sql "select group_concat(columnname) from (select columnname from comdb2_columns where tablename='cc_base' order by 1)")
[[ $c == c15,id ]] && ok cc_alters_applied || bad cc_alters_applied "columns $c, want c15,id"
finish
