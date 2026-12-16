#!/usr/bin/env bash
# usage: leak.sh <build> <db> [n]: the csc2 pool must not grow over n (default 500)
# scans that fail before a schema change. Scans and memstat must hit one node (EXT_HOST).
source "$(dirname "$0")/lib.sh"
N=${3:-500}
echo "[leak]"
used() { sql "exec procedure sys.cmd.send('memstat CSC2')" | awk '/CSC2/ {print $(NF-2)}' | head -1; }
scan() { for i in $(seq $1); do
  sql "CREATE TABLE lk$i {schema { int id cstring ev[16] byte b[2] dbstore=x'0a0b' } keys { \"PK\" = id \"EV\" = ev {where ev = 'abcdefghijklmnop'} }} PARTITIONED BY bogus" >/dev/null
done; }
scan 20; a=$(used); scan $N; b=$(used)
echo "  csc2 pool in use: ${a:-none} after 20 scans, ${b:-none} after $((N+20))"
[[ -n $b && ${a:-0} == "$b" ]] && ok leak_pool_flat || bad leak_pool_flat "pool grew from ${a:-none} to ${b:-none}"
finish
