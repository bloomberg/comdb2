#!/usr/bin/env bash
# The local db reads two tables of the secondary db on one connection, so the
# second table's schema load runs with sqlite_master already present in the
# remote schema. That table has an index on a lua function that is
# deterministic on the remote but not locally, which makes the local parse of
# its CREATE INDEX fail. The logged error must say the schema is malformed, as
# it does for the first table of a remote db, not blame an ALTER.

L() { $CDB2SQL_EXE $CDB2_OPTIONS $DBNAME default "$@"; }
R() { $CDB2SQL_EXE $SECONDARY_CDB2_OPTIONS $SECONDARY_DBNAME default "$@"; }

proc='{local function remschf(v) return v end}$$'

R - >/dev/null <<EOF
create procedure remschf version 'v1' $proc
EOF
R "create lua scalar function remschf deterministic" >/dev/null
R "create table remsch1(a int)" >/dev/null
R "create table remsch2(a int, b int)" >/dev/null
R "create index remsch2_ix on remsch2(cast(remschf(b) as int))" >/dev/null

L - >/dev/null <<EOF
create procedure remschf version 'v1' $proc
EOF
L "create lua scalar function remschf" >/dev/null

L - 2>&1 <<EOF
select count(*) from LOCAL_${SECONDARY_DBNAME}.remsch1
select count(*) from LOCAL_${SECONDARY_DBNAME}.remsch2
EOF

# The client only sees "no such table"; the schema error is in the server log.
for i in $(seq 1 10); do
    err=$(cat ${TESTDIR}/logs/${DBNAME}*.db 2>/dev/null | tr -d '\r' | grep -o "failed to find table .*remsch2 rc=.*" | head -1)
    [[ -n "$err" ]] && break
    sleep 1
done
echo "$err"
