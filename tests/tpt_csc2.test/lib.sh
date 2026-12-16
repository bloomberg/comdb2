# Sourced by the harness scripts: lib.sh <build-dir> <dbname>.
# Starts a throwaway local db, or with EXT_DB=1 uses the existing db <dbname>
# (EXT_HOST pins one node). Defines sql, check, ok/bad and finish.
B=$(realpath -m "$1"); DB=$2
pass=0; fail=0; failed=()
ok()  { pass=$((pass+1)); echo "  PASS $1"; }
bad() { fail=$((fail+1)); failed+=("$1"); echo "  FAIL $1: $2"; }
finish() { echo "TOTAL pass=$pass fail=$fail"; (( fail == 0 )) || { printf '  failed: %s\n' "${failed[@]}"; exit 1; }; }
T="PARTITIONED BY TIME PERIOD 'daily' RETENTION 2 START '2030-01-01T00:00:00 UTC'"
if [[ -n ${EXT_DB:-} ]]; then
    sql() { timeout 300 cdb2sql ${CDB2_OPTIONS:-} -tabs "$DB" ${EXT_HOST:+--host $EXT_HOST} default "$1" 2>&1; }
else
    D=/tmp/tpt-harness/$DB
    rm -rf $D; mkdir -p $D; printf 'name %s\ndir %s\n' $DB $D > $D/$DB.lrl
    $B/db/comdb2 --create $DB --no-global-lrl --lrl $D/$DB.lrl >$D/init.log 2>&1
    $B/db/comdb2 $DB --no-global-lrl --lrl $D/$DB.lrl >$D/db.log 2>&1 & DBPID=$!
    trap 'kill $DBPID 2>/dev/null; wait $DBPID 2>/dev/null' EXIT
    sql() { timeout 300 $B/tools/cdb2sql/cdb2sql -tabs $DB local "$1" 2>&1; }
    for _ in $(seq 120); do [[ $(sql 'select 1') == 1 ]] && break; sleep 0.5; done
fi
