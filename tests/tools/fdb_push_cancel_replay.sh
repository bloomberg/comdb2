# A client transaction on the source db writes a remote table (a pushed remote
# write) and a local table. Every COMMIT fails verify (debug.invalid_genid), so
# the source replays the transaction; debug_replay_commit_pause_ms holds each
# replay just before its COMMIT, and the test stops the transaction there:
#
#   2pc off: the first COMMIT already committed the remote write, so a cancel
#            is ignored: the retries go on, COMMIT returns 0, the remote has
#            one row and the local write is applied.
#   2pc on:  a cancel fails the transaction with rc 2; neither db keeps its
#            writes.
#
# In both the retries stop once the client has its answer, and the next
# statement on the connection runs.
#
# Sourced by fdb_push_txn (2pc off) and fdb_push_txn_2pc (2pc on). Needs SRC
# and REM (cdb2sql --tabs commands for the source and remote dbs), RTBL (the
# remote table t, as named on the source), SECONDARY_DBNAME (the source db, for
# its logs) and failexit.

TWOPC=$($SRC default "select value from comdb2_tunables where name='enable_2pc'")
SRCMASTER=$($SRC default "select host from comdb2_cluster where is_master='Y'")
SRCREPLICANT=$($SRC default "select host from comdb2_cluster where is_master='N' limit 1")
SRCREPLICANT=${SRCREPLICANT:-$SRCMASTER}
SRCNODES=${CLUSTER:-$SRCMASTER}

# $1: tunable, $2: value; set on every node of the source db
src_set_all()
{
    local node
    for node in $SRCNODES; do
        $SRC --host $node "put tunable '$1' $2" > /dev/null || failexit "put tunable $1 $2 on $node"
    done
}

# verify replays of the source db, summed over its nodes (a replay runs on the
# node its client is on)
src_replays()
{
    local node total=0
    for node in $SRCNODES; do
        total=$((total + $($SRC --host $node "select value from comdb2_metrics where name='verify_replays'")))
    done
    echo $total
}

# $1: seconds, $2: what is waited for, $3: condition (eval'd). Polls the
# condition and prints what it waits for; returns 1 if it is still false after
# $1 seconds.
cr_wait_until()
{
    local end=$((SECONDS + $1))
    echo "waiting up to $1s for $2"
    until eval "$3"; do
        (( SECONDS < end )) || { echo "timed out after $1s waiting for $2"; return 1; }
        sleep 0.05
    done
}

# $1: node; true if a replay runs there
replay_running()
{
    $SRC --host $1 "exec procedure sys.cmd.send('sql dump')" | grep -q '\[replay\]'
}

# $1: "remote first" or "local first" (order of the two writes)
# $2: remote id
# $3: how the transaction is stopped: "id" (sql cancel <id>), "uuid" (sql
#     ucancel uuid <connection>) or "kill" (the client is killed)
# $4: source node the client runs on
# $5: "again": the replay the cancel lands in fails verify too, so at least one
#     more replay runs after the cancel
cancel_replay()
{
    local order=$1 rid=$2 how=$3 node=$4 again=$5
    local label="$how just before a replayed COMMIT ($order, on $node${again:+, one more replay})"
    local w1 w2 txpid id="" uuid n r0 r1 sum0 sum rows
    echo "== $label"
    sum0=$($SRC default "select sum(a) from ct")
    w1="insert into ${RTBL} values ($rid)"
    w2="update ct set a = a + 1"
    [[ "$order" == "local first" ]] && { w2="$w1"; w1="update ct set a = a + 1"; }
    # every COMMIT fails verify until the test turns this off
    $SRC --host $SRCMASTER "put tunable 'debug.invalid_genid' 1" > /dev/null
    printf '%s\n' "begin" "$w1" "$w2" "commit" "select 'next', count(*) from ${RTBL} where id=$rid" |
        $SRC --host $node - > cancel_replay.out 2>&1 &
    txpid=$!
    cr_wait_until 30 "a replay waiting at its COMMIT on $node" \
        "id=\$(\$SRC --host $node \"exec procedure sys.cmd.send('sql dump')\" | grep -i '\\[replay\\] commit\$' | cut -f2 -d' '); [[ -n \"\$id\" ]]" ||
        failexit "$label: no replay waiting at its COMMIT"
    # without the cancel, this replay's COMMIT would now succeed
    [[ -z "$again" ]] && $SRC --host $SRCMASTER "put tunable 'debug.invalid_genid' 0" > /dev/null
    case $how in
    id)
        $SRC --host $node "exec procedure sys.cmd.send('sql cancel $id')" | grep -q "was told to stop" ||
            failexit "$label: the cancel missed the replay"
        ;;
    uuid)
        uuid=$($SRC --host $node "select uuid from comdb2_connections where pid=$txpid")
        [[ -z "$uuid" ]] && failexit "$label: no connection for the client"
        $SRC --host $node "exec procedure sys.cmd.send('sql ucancel uuid $uuid')" > /dev/null
        ;;
    kill)
        kill -9 $txpid
        wait $txpid 2>/dev/null
        ;;
    esac
    if [[ -n "$again" ]]; then
        # let the next replay commit once it started (2pc off), or once the
        # client has its answer (2pc on)
        r0=$(src_replays)
        cr_wait_until 60 "the client to answer or a replay after the cancel" \
            "! kill -0 $txpid 2>/dev/null || (( \$(src_replays) > r0 ))" ||
            failexit "$label: no answer and no replay after the cancel"
        $SRC --host $SRCMASTER "put tunable 'debug.invalid_genid' 0" > /dev/null
    fi
    if [[ "$how" == "kill" ]]; then
        # nobody is left to answer: soon no replay runs, and no new one starts
        echo "waiting up to 100 checks (about 70s) for no replay on $node after the client left"
        for ((n = 0; n < 100; n++)); do
            r1=$(src_replays)
            if ! replay_running $node; then
                sleep 0.5
                ! replay_running $node && (( $(src_replays) == r1 )) && break
            fi
            sleep 0.2
        done
        (( n < 100 )) || failexit "$label: still retrying after the client left"
    else
        if ! cr_wait_until 30 "the client to answer" "! kill -0 $txpid 2>/dev/null"; then
            kill $txpid
            failexit "$label: transaction never answered"
        fi
        r1=$(src_replays)
        # each replay waits 4s before its COMMIT, so a retry that goes on keeps one in sql dump
        # the count is read again 0.5s after sql dump showed no replay, so a dump that fell
        # between two replays does not pass
        cr_wait_until 30 "no replay on $node after the answer" "! replay_running $node" && sleep 0.5 &&
            (( $(src_replays) == r1 )) || failexit "$label: still retrying after the answer"
    fi
    cat cancel_replay.out
    # what the source saw at each remote commit so far (writes 0: not counted as written)
    cat ${TESTDIR}/logs/${SECONDARY_DBNAME}*.db 2>/dev/null | grep -E "DISTTXN REPL|failed to get effects" | tail -4
    rows=$($REM default "select count(*) from t where id=$rid")
    sum=$($SRC default "select sum(a) from ct")
    echo "$label: remote rows $rows, local sum $sum (was $sum0)"
    # ct has 100 rows: the local write adds 100 to the sum
    if [[ "$how" == "kill" ]]; then
        [[ "$sum" == "$sum0" || "$sum" == "$((sum0 + 100))" ]] || failexit "$label: local write partly applied"
        if [[ "$TWOPC" == "ON" ]]; then
            # 2pc on: either outcome, as long as the two dbs agree
            [[ "$rows" == "0" && "$sum" == "$sum0" ]] || [[ "$rows" == "1" && "$sum" == "$((sum0 + 100))" ]] ||
                failexit "$label: the two dbs disagree"
        else
            # 2pc off: the remote row is committed, so the replay finishes the local half
            [[ "$rows" == "1" ]] || failexit "$label: remote has $rows rows, expected 1"
            [[ "$sum" == "$((sum0 + 100))" ]] || failexit "$label: local write not applied"
        fi
    elif [[ "$TWOPC" == "ON" ]]; then
        grep -q "failed with rc 2 transaction cancelled during verify retries" cancel_replay.out ||
            failexit "$label: did not fail with the cancel error"
        [[ "$rows" == "0" ]] || failexit "$label: remote has $rows rows, expected 0"
        [[ "$sum" == "$sum0" ]] || failexit "$label: local write applied"
        grep -qx $'next\t0' cancel_replay.out || failexit "$label: next statement failed"
    else
        grep -q "failed with rc" cancel_replay.out && failexit "$label: the cancel was not ignored"
        [[ "$rows" == "1" ]] || failexit "$label: remote has $rows rows, expected 1"
        [[ "$sum" == "$((sum0 + 100))" ]] || failexit "$label: local write not applied"
        grep -qx $'next\t1' cancel_replay.out || failexit "$label: next statement failed"
    fi
}

# $1: first remote id; ids $1 to $1+5 must not exist in the remote table t
run_cancel_replay_cases()
{
    local rid=$1 retry_max before_backoff backoff
    $SRC default "create table ct(a int)" || failexit "create table ct"
    $SRC default "insert into ct select value from generate_series(1, 100)" || failexit "populate ct"
    retry_max=$($SRC default "select value from comdb2_tunables where name='osql_verify_retry_max'")
    before_backoff=$($SRC default "select value from comdb2_tunables where name='verify_retry_count_before_backoff'")
    backoff=$($SRC default "select value from comdb2_tunables where name='verify_retry_backoff_ms'")
    # replays run back to back and never run out; each one waits 4s before its COMMIT
    src_set_all osql_verify_retry_max 100000
    src_set_all verify_retry_count_before_backoff 100000
    src_set_all verify_retry_backoff_ms 0
    src_set_all debug_replay_commit_pause_ms 4000
    # the source logs each remote commit (DISTTXN REPL ... writes N), printed per case
    src_set_all debug_disttxn_trace 1
    # reading the remote's effects fails after its commit: the source must still
    # count the remote as written (2pc off: committed, so the cancel is ignored;
    # 2pc on: a participant, so the cancel fails the transaction). Runs first so
    # a failure of a later case does not hide it.
    src_set_all debug_fdb_get_effects_fail 1
    cancel_replay "remote first" $((rid + 5)) id $SRCREPLICANT
    src_set_all debug_fdb_get_effects_fail 0
    cat ${TESTDIR}/logs/${SECONDARY_DBNAME}*.db 2>/dev/null | grep -q "failed to get effects rc -1" ||
        failexit "debug_fdb_get_effects_fail: no failed get effects in the source logs"
    # on a single node, the replicant is the master
    cancel_replay "remote first" $rid id $SRCREPLICANT
    cancel_replay "local first" $((rid + 1)) id $SRCMASTER
    cancel_replay "remote first" $((rid + 2)) uuid $SRCMASTER
    cancel_replay "remote first" $((rid + 3)) id $SRCREPLICANT again
    cancel_replay "remote first" $((rid + 4)) kill $SRCREPLICANT
    src_set_all debug_disttxn_trace 0
    src_set_all debug_replay_commit_pause_ms 0
    src_set_all osql_verify_retry_max $retry_max
    src_set_all verify_retry_count_before_backoff $before_backoff
    src_set_all verify_retry_backoff_ms $backoff
}
