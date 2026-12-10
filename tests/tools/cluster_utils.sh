#!/usr/bin/env bash

. ${TESTSROOTDIR}/tools/write_prompt.sh
. ${TESTSROOTDIR}/tools/waitmach.sh

if [[ -z "$sleeptime" ]]; then 
    sleeptime=5
fi

function get_master
{
    [[ "$debug" == 1 ]] && set -x
    typeset func="get_master"
    x=$($CDB2SQL_EXE $CDB2_OPTIONS --tabs $DBNAME default 'exec procedure sys.cmd.send("bdb cluster")' 2>/dev/null | grep MASTER | cut -f1 -d":" | tr -d '[:space:]')
    echo "$x"
}

function bounce_node
{
    [[ "$debug" == 1 ]] && set -x
    typeset func="bounce_node"
    typeset node=${1}
    typeset sleeptime=${2:-5}
    write_prompt $func "Running $func"
    $CDB2SQL_EXE $CDB2_OPTIONS --tabs $DBNAME --host $node "exec procedure sys.cmd.send(\"exit\")"
    sleep $sleeptime
    if [ $node == $(hostname) ] ; then
        (
            kill -9 $(cat ${TMPDIR}/${DBNAME}.${node}.pid)
            sleep $sleeptime
            ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl $DBDIR/${DBNAME}.lrl -pidfile ${TMPDIR}/${DBNAME}.${node}.pid 2>&1 | gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >$TESTDIR/logs/${DBNAME}.${node}.db 2>&1
        ) &
    else
        PARAMS="$DBNAME --no-global-lrl"
        CMD="sleep $sleeptime ; source ${TESTDIR}/replicant_vars ; ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl $DBDIR/${DBNAME}.lrl -pidfile ${TMPDIR}/${DBNAME}.pid"
        kill -9 $(cat ${TMPDIR}/${DBNAME}.${node}.pid)
        ssh -o StrictHostKeyChecking=no -tt $node ${CMD} 2>&1 </dev/null > >(gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >> $TESTDIR/logs/${DBNAME}.${node}.db) &
        echo $! > ${TMPDIR}/${DBNAME}.${node}.pid
    fi
}

function bounce_cluster
{
    [[ "$debug" == 1 ]] && set -x
    typeset func="bounce_cluster"
    typeset sleeptime=${1:-5}
    write_prompt $func "Running $func"
    for node in $CLUSTER ; do
        $CDB2SQL_EXE $CDB2_OPTIONS --tabs $DBNAME --host $n "exec procedure sys.cmd.send(\"exit\")" &
    done
    wait
    sleep $sleeptime

    REP_ENV_VARS="${DBDIR}/replicant_env_vars"
    for node in $CLUSTER ; do
        PARAMS="$DBNAME --no-global-lrl"
        CMD="sleep $sleeptime ; source ${REP_ENV_VARS} ; ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.pid"
        if [ $node == $(hostname) ] ; then
            (
                kill -9 $(cat ${TMPDIR}/${DBNAME}.${node}.pid)
                mv --backup=numbered $LOGDIR/${DBNAME}.db $LOGDIR/${DBNAME}.db.1
                sleep $sleeptime
                ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.${node}.pid 2>&1 | gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >$TESTDIR/logs/${DBNAME}.${node}.db 2>&1
            ) &
        else
            kill -9 $(cat ${TMPDIR}/${DBNAME}.${node}.pid)
            mv --backup=numbered $LOGDIR/${DBNAME}.${node}.db $LOGDIR/${DBNAME}.${node}.db.1
            ssh -o StrictHostKeyChecking=no -tt $node ${CMD} 2>&1 </dev/null > >(gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >> $TESTDIR/logs/${DBNAME}.${node}.db) &
            echo $! > ${TMPDIR}/${DBNAME}.${node}.pid
        fi
    done
}

function bounce_local
{
    [[ "$debug" == 1 ]] && set -x
    typeset func="bounce_local"
    typeset sleeptime=${1:-5}
    write_prompt $func "Running $func"
    $CDB2SQL_EXE $CDB2_OPTIONS --tabs $DBNAME default "exec procedure sys.cmd.send(\"exit\")"
    sleep $sleeptime
    (
        PARAMS="$DBNAME --no-global-lrl"
        kill -9 $(cat ${TMPDIR}/${DBNAME}.pid)
        sleep $sleeptime
        ${DEBUG_PREFIX} ${COMDB2_EXE} $PARAMS --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.pid 2>&1 | gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >>$TESTDIR/logs/${DBNAME}.db &
    ) &
}

function bounce_database
{
    [[ "$debug" == 1 ]] && set -x
    typeset func="bounce_database"
    typeset sleeptime=${1:-5}
    write_prompt $func "Running $func"

    if [[ -n "$CLUSTER" ]]; then
        bounce_cluster $sleeptime
    else
        bounce_local $sleeptime
    fi
}

function abort_by_pidfile() {
    local pidfile=$1
    local node=$2
    local pid=0

    if [[ -n "$node" ]]; then
        pid=$(ssh -n -o StrictHostKeyChecking=no $node "cat $pidfile")
    else
        pid=$(cat $pidfile)
    fi

    if [[ -n "$pid" ]]; then
        if [[ -n "$node" ]]; then
            echo "ssh $node kill -6 $pid"
            ssh -n -o StrictHostKeyChecking=no $node "kill -6 $pid"
        else
            echo "kill -6 $pid"
            kill -6 $pid
        fi
    else
        failexit "abort_by_pidfile: could not read pid from pidfile $pidfile"
    fi
}

function abort_cluster() {
    TMPDIR=${TMPDIR:-${TESTDIR}/tmp}
    if [[ -n "$CLUSTER" ]]; then
        for node in $CLUSTER ; do
            abort_by_pidfile ${TMPDIR}/${DBNAME}.pid $node
        done
    else
        abort_by_pidfile ${TMPDIR}/${DBNAME}.pid
    fi
}

function kill_by_pidfile() {
    pidfile=$1
    if [[ -f $pidfile ]]; then
        local pid=$(cat $pidfile)
        ps -p $pid -o args | grep -q "comdb2 ${DBNAME}"
        if [[ $? -eq 0 ]]; then
            echo "kill -9 $pid"
            kill -9 $pid
        fi
        rm -f $pidfile
    else
        failexit "kill_by_pidfile: pidfile $pidfile does not exist"
    fi
}


function kill_restart_node
{
    node=$1
    if [ -z "$node" ] ; then # if not set
        failexit "kill_restart_node: needs node to be passed in as parameter"
    fi
    delay=$2
    if [ -z "$delay" ] ; then # if not set
        delay=0
    fi
    dowait=$3
    if [ -z "$dowait" ] ; then
        dowait=1
    fi

    pushd $DBDIR
    # cdb2sql ${CDB2_OPTIONS} --tabs --host $node $DBNAME  'exec procedure sys.cmd.send("flush")'
    export LOGDIR=$TESTDIR/logs

    if [ -n "$CLUSTER" ] ; then
        kill_by_pidfile ${TMPDIR}/${DBNAME}.${node}.pid
        mv --backup=numbered $LOGDIR/${DBNAME}.${node}.db $LOGDIR/${DBNAME}.${node}.db.1
        sleep $delay
        if [ $node == `hostname` ] ; then
            PARAMS="--no-global-lrl --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.${node}.pid"
            ${DEBUG_PREFIX} $COMDB2_EXE ${DBNAME} ${PARAMS} &> $LOGDIR/${DBNAME}.${node}.db &
        else
            PARAMS="--no-global-lrl --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.${node}.pid"
            # REP_ENV_VARS is only set by bounce_node; without it the node
            # restarts without COMDB2_ROOT and uses the build default paths
            CMD="cd ${DBDIR}; source ${REP_ENV_VARS:-${DBDIR}/replicant_env_vars} ; ${DEBUG_PREFIX} $COMDB2_EXE ${DBNAME} ${PARAMS} 2>&1 | tee $TESTDIR/${DBNAME}.db"
            ssh -n -o StrictHostKeyChecking=no -tt $node ${CMD} &> $LOGDIR/${DBNAME}.${node}.db &
            echo $! > ${TMPDIR}/${DBNAME}.${node}.pid
        fi
    else
        kill_by_pidfile ${TMPDIR}/${DBNAME}.pid
        mv --backup=numbered $LOGDIR/${DBNAME}.db $LOGDIR/${DBNAME}.db.1
        sleep $delay
        echo "$DBNAME: starting single node"
        PARAMS="--no-global-lrl --lrl $DBDIR/${DBNAME}.lrl --pidfile ${TMPDIR}/${DBNAME}.pid"
        echo "${DEBUG_PREFIX} $COMDB2_EXE ${DBNAME} ${PARAMS} &> $LOGDIR/${DBNAME}.db"
        ${DEBUG_PREFIX} $COMDB2_EXE ${DBNAME} ${PARAMS} &> $LOGDIR/${DBNAME}.db &
    fi

    popd

    if [[ "$dowait" == "1" ]]; then
        waitmach $node
    fi
}

function kill_restart_secondary_node
{
    node=$1
    if [ -z "$node" ] ; then # if not set
        failexit "kill_restart_node: needs node to be passed in as parameter"
    fi
    delay=$2
    if [ -z "$delay" ] ; then # if not set
        delay=0
    fi

    pushd $SECONDARY_DBDIR
    # cdb2sql ${CDB2_OPTIONS} --tabs --host $node $SECONDARY_DBNAME  'exec procedure sys.cmd.send("flush")'
    export LOGDIR=$TESTDIR/logs

    if [ -n "$CLUSTER" ] ; then
        kill_by_pidfile ${TMPDIR}/${SECONDARY_DBNAME}.${node}.pid
        mv --backup=numbered $LOGDIR/${SECONDARY_DBNAME}.${node}.db $LOGDIR/${SECONDARY_DBNAME}.${node}.db.1
        sleep $delay
        if [ $node == `hostname` ] ; then
            PARAMS="--no-global-lrl --lrl $SECONDARY_DBDIR/${SECONDARY_DBNAME}.lrl --pidfile ${TMPDIR}/${SECONDARY_DBNAME}.${node}.pid"
            ${DEBUG_PREFIX} $COMDB2_EXE ${SECONDARY_DBNAME} ${PARAMS} &> $LOGDIR/${SECONDARY_DBNAME}.${node}.db &
        else
            PARAMS="--no-global-lrl --lrl $SECONDARY_DBDIR/${SECONDARY_DBNAME}.lrl --pidfile ${TMPDIR}/${SECONDARY_DBNAME}.${node}.pid"
            CMD="cd ${SECONDARY_DBDIR}; source ${REP_ENV_VARS} ; ${DEBUG_PREFIX} $COMDB2_EXE ${SECONDARY_DBNAME} ${PARAMS} 2>&1 | tee $TESTDIR/${SECONDARY_DBNAME}.db"
            ssh -n -o StrictHostKeyChecking=no -tt $node ${CMD} &> $LOGDIR/${SECONDARY_DBNAME}.${node}.db &
            echo $! > ${TMPDIR}/${SECONDARY_DBNAME}.${node}.pid
        fi
    else
        kill_by_pidfile ${TMPDIR}/${SECONDARY_DBNAME}.pid
        mv --backup=numbered $LOGDIR/${SECONDARY_DBNAME}.db $LOGDIR/${SECONDARY_DBNAME}.db.1
        sleep $delay
        echo "$SECONDARY_DBNAME: starting single node"
        PARAMS="--no-global-lrl --lrl $SECONDARY_DBDIR/${SECONDARY_DBNAME}.lrl --pidfile ${TMPDIR}/${SECONDARY_DBNAME}.pid"
        echo "${DEBUG_PREFIX} $COMDB2_EXE ${SECONDARY_DBNAME} ${PARAMS} &> $LOGDIR/${SECONDARY_DBNAME}.db"
        ${DEBUG_PREFIX} $COMDB2_EXE ${SECONDARY_DBNAME} ${PARAMS} &> $LOGDIR/${SECONDARY_DBNAME}.db &
    fi

    popd

    waitmach $node $SECONDARY_DBNAME
}

function kill_restart_tertiary_node
{
    node=$1
    if [ -z "$node" ] ; then # if not set
        failexit "kill_restart_node: needs node to be passed in as parameter"
    fi
    delay=$2
    if [ -z "$delay" ] ; then # if not set
        delay=0
    fi

    pushd $TERTIARY_DBDIR
    # cdb2sql ${CDB2_OPTIONS} --tabs --host $node $TERTIARY_DBNAME  'exec procedure sys.cmd.send("flush")'
    export LOGDIR=$TESTDIR/logs

    if [ -n "$CLUSTER" ] ; then
        kill_by_pidfile ${TMPDIR}/${TERTIARY_DBNAME}.${node}.pid
        mv --backup=numbered $LOGDIR/${TERTIARY_DBNAME}.${node}.db $LOGDIR/${TERTIARY_DBNAME}.${node}.db.1
        sleep $delay
        if [ $node == `hostname` ] ; then
            PARAMS="--no-global-lrl --lrl $TERTIARY_DBDIR/${TERTIARY_DBNAME}.lrl --pidfile ${TMPDIR}/${TERTIARY_DBNAME}.${node}.pid"
            ${DEBUG_PREFIX} $COMDB2_EXE ${TERTIARY_DBNAME} ${PARAMS} &> $LOGDIR/${TERTIARY_DBNAME}.${node}.db &
        else
            PARAMS="--no-global-lrl --lrl $TERTIARY_DBDIR/${TERTIARY_DBNAME}.lrl --pidfile ${TMPDIR}/${TERTIARY_DBNAME}.${node}.pid"
            CMD="cd ${TERTIARY_DBDIR}; source ${REP_ENV_VARS} ; ${DEBUG_PREFIX} $COMDB2_EXE ${TERTIARY_DBNAME} ${PARAMS} 2>&1 | tee $TESTDIR/${TERTIARY_DBNAME}.db"
            ssh -n -o StrictHostKeyChecking=no -tt $node ${CMD} &> $LOGDIR/${TERTIARY_DBNAME}.${node}.db &
            echo $! > ${TMPDIR}/${TERTIARY_DBNAME}.${node}.pid
        fi
    else
        kill_by_pidfile ${TMPDIR}/${TERTIARY_DBNAME}.pid
        mv --backup=numbered $LOGDIR/${TERTIARY_DBNAME}.db $LOGDIR/${TERTIARY_DBNAME}.db.1
        sleep $delay
        echo "$TERTIARY_DBNAME: starting single node"
        PARAMS="--no-global-lrl --lrl $TERTIARY_DBDIR/${TERTIARY_DBNAME}.lrl --pidfile ${TMPDIR}/${TERTIARY_DBNAME}.pid"
        echo "${DEBUG_PREFIX} $COMDB2_EXE ${TERTIARY_DBNAME} ${PARAMS} &> $LOGDIR/${TERTIARY_DBNAME}.db"
        ${DEBUG_PREFIX} $COMDB2_EXE ${TERTIARY_DBNAME} ${PARAMS} &> $LOGDIR/${TERTIARY_DBNAME}.db &
    fi

    popd

    waitmach $node $TERTIARY_DBNAME
}

function wait_for_cluster
{
    for node in ${CLUSTER} ; do
        waitmach ${node}
    done
}

get_node_gen() {
    local -r node=${1}
    local gen

    set -o pipefail

    gen=$(${CDB2SQL_EXE} --host ${node} ${CDB2_OPTIONS} ${DBNAME} default \
        "exec procedure sys.cmd.send('bdb repstat')" | awk '/st_gen:/ {print $2}' | sed 's/[^0-9]*//g')
    if (( $? != 0 )); then
        return 1
    fi
    
    if [[ -z "${gen}" ]]; then
        return 1
    fi

    echo "${gen}"
}

get_master_and_fail_if_not_found() {
    local -r func=${FUNCNAME[0]}

    local master
    master=$(${CDB2SQL_EXE} --tabs ${CDB2_OPTIONS} ${DBNAME} default \
        "select host from comdb2_cluster where is_master='Y'")
    if (( $? != 0 )); then
        return 1
    fi

    if [[ -z "${master}" ]]; then
        return 1
    fi

    echo "${master}"
}

get_num_incoherent() {
    local -r master=$1

    local num_incoherent
    num_incoherent=$(${CDB2SQL_EXE} --tabs --host ${master} ${CDB2_OPTIONS} ${DBNAME} default \
        "select count(*) from comdb2_cluster where coherent_state != 'coherent'")
    if (( $? != 0 )); then
        return 1
    fi

    echo "${num_incoherent}"
}

wait_for_coherent_cluster() {
    local -r func=${FUNCNAME[0]}
    local -r timeout=$1
    local -r deadline=$(( SECONDS + timeout ))

    local master num_incoherent
    while (( SECONDS < deadline )); do
        if master=$(get_master_and_fail_if_not_found) &&
           num_incoherent=$(get_num_incoherent ${master}) &&
           [[ "${num_incoherent}" == "0" ]]; then
            return 0
        fi
        sleep 1
    done

    echo "${func}: cluster not coherent after ${timeout}s"
    ${CDB2SQL_EXE} --tabs ${CDB2_OPTIONS} ${DBNAME} default \
        "select host, is_master, coherent_state from comdb2_cluster"
    return 1
}

# Optional $1: give up after this many seconds. Without it a node that never
# catches up blocks the caller forever.
downgrade_master() {
    local -r func=${FUNCNAME[0]}
    local -r downgrade_wait_seconds=5
    local -r timeout=${1:-0}
    local -r deadline=$(( SECONDS + timeout ))

    _downgrade_master_expired() {
        if (( timeout > 0 && SECONDS >= deadline )); then
            echo "${func}: timed out after ${timeout}s waiting for $1"
            return 0
        fi
        return 1
    }

    local master
    if ! master=$(get_master_and_fail_if_not_found); then
        echo "${func}: could not get master"
        return 1
    fi

    local gen
    if ! gen=$(get_node_gen ${master}); then
        echo "${func}: could not get generation number from master"
        return 1
    fi

    if ! ${CDB2SQL_EXE} --host ${master} ${CDB2_OPTIONS} ${DBNAME} default \
        "exec procedure sys.cmd.send('downgrade')"; then
        echo "${func}: Could not send downgrade command to master"
        return 1
    fi

    # Wait for election to start
    next_gen=${gen}
    while (( next_gen == gen )); do
        _downgrade_master_expired "election to start on old master ${master}" && return 1
        sleep ${downgrade_wait_seconds}
        next_gen=$(get_node_gen ${master})
        if (( $? != 0 )); then
            # The old master may be unavailable for a while during election,
            # so if we can't get its generation number then wait and retry.
            next_gen=${gen}
        fi
    done

    # Wait for a new master to be elected
    while ! master=$(get_master_and_fail_if_not_found); do
        _downgrade_master_expired "new master" && return 1
        sleep ${downgrade_wait_seconds}
    done

    # Wait for cluster to become coherent
    num_incoherent=$(get_num_incoherent ${master})
    while (( num_incoherent > 0 )); do
        _downgrade_master_expired "${num_incoherent} incoherent node(s)" && return 1
        sleep ${downgrade_wait_seconds}
        num_incoherent=$(get_num_incoherent ${master})
    done

    # Double check that the cluster is up
    wait_for_cluster
}

stop_all_nodes() {
    if [[ -z "$CLUSTER" ]]; then
        kill_by_pidfile ${TMPDIR}/${DBNAME}.pid
        return
    fi
    for node in $CLUSTER; do
        kill_by_pidfile ${TMPDIR}/${DBNAME}.${node}.pid
    done
}

start_all_nodes() {
    local SSH="ssh -n -o StrictHostKeyChecking=no -tt"
    local LOGDIR=$TESTDIR/logs

    PARAMS="$DBNAME --no-global-lrl"

    if [[ -z "$CLUSTER" ]]; then
        mv --backup=numbered $LOGDIR/${DBNAME}.db $LOGDIR/${DBNAME}.db.1
        ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl ${DBDIR}/${DBNAME}.lrl -pidfile ${TMPDIR}/${DBNAME}.pid 2>&1 | gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >$TESTDIR/logs/${DBNAME}.db 2>&1 &
        return
    fi 

    for node in $CLUSTER; do
        mv --backup=numbered $LOGDIR/${DBNAME}.${node}.db $LOGDIR/${DBNAME}.${node}.db.1
        if [ $node == $(hostname) ] ; then
            ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl ${DBDIR}/${DBNAME}.lrl -pidfile ${TMPDIR}/${DBNAME}.$node.pid 2>&1 | gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >$TESTDIR/logs/${DBNAME}.${node}.db 2>&1 &
        else
            CMD="source ${TESTDIR}/replicant_vars ; ${DEBUG_PREFIX} ${COMDB2_EXE} ${PARAMS} --lrl ${DBDIR}/${DBNAME}.lrl -pidfile ${TMPDIR}/${DBNAME}.${node}.pid"
            $SSH $node ${CMD} 2>&1 </dev/null > >(gawk '{ print strftime("%H:%M:%S>"), $0; fflush(); }' >> $TESTDIR/logs/${DBNAME}.${node}.db) &
            echo $! > ${TMPDIR}/${DBNAME}.${node}.pid
        fi
    done
}
