#!/usr/bin/env bash
# Create a time-partitioned table from csc2 in one statement. Starts a throwaway
# local db, or with EXT_DB=1 uses the existing db <dbname> (see README).
#
# usage: run.sh <build-dir> <dbname> [group...]
#   groups: regress before after ws   (default: regress before after)
#   "regress" must pass on upstream/main; "before" covers
#   CREATE TABLE t PARTITIONED BY ... {csc2}; "after" covers
#   CREATE TABLE t {csc2} PARTITIONED BY ...
set -u
BUILD=$(realpath -m "$1"); DB=$2; shift 2
GROUPS_TO_RUN=${*:-regress before after}
COMDB2=$BUILD/db/comdb2
CDB2SQL=$BUILD/tools/cdb2sql/cdb2sql
DIR=/tmp/tpt-harness/$DB
START="'2030-01-01T00:00:00 UTC'"
TPT="PARTITIONED BY TIME PERIOD 'daily' RETENTION 2 START $START"
BADTPT="PARTITIONED BY TIME PERIOD 'fortnightly' RETENTION 2 START $START"
CSC2='{schema { int id cstring ev[16] } keys { "PK" = id }}'

pass=0; fail=0; failed=()

sql() { "$CDB2SQL" -tabs "$DB" local "$1" 2>&1; }

start_db() {
    rm -rf "$DIR"; mkdir -p "$DIR"
    printf 'name %s\ndir %s\n' "$DB" "$DIR" > "$DIR/$DB.lrl"
    "$COMDB2" --create "$DB" --no-global-lrl --lrl "$DIR/$DB.lrl" > "$DIR/init.log" 2>&1 \
        || { echo "create failed, see $DIR/init.log"; exit 2; }
    "$COMDB2" "$DB" --no-global-lrl --lrl "$DIR/$DB.lrl" --pidfile "$DIR/pid" > "$DIR/db.log" 2>&1 &
    DBPID=$!
    for _ in $(seq 120); do
        [[ $(sql 'select 1') == 1 ]] && return
        kill -0 $DBPID 2>/dev/null || { echo "db died, see $DIR/db.log"; exit 2; }
        sleep 0.5
    done
    echo "db never became ready, see $DIR/db.log"; exit 2
}
stop_db() { kill "$DBPID" 2>/dev/null; wait "$DBPID" 2>/dev/null; }
trap stop_db EXIT

# EXT_DB=1: use the existing db <dbname> (e.g. a test-suite cluster) instead of starting one.
if [[ -n ${EXT_DB:-} ]]; then
    sql() { cdb2sql ${CDB2_OPTIONS:-} -tabs "$DB" ${EXT_HOST:+--host $EXT_HOST} default "$1" 2>&1; }
    start_db() { :; }
    stop_db() { :; }
fi

ok()  { pass=$((pass+1)); echo "  PASS $1"; }
bad() { fail=$((fail+1)); failed+=("$1"); echo "  FAIL $1: $2"; }

# expect_ok <case> <sql>: statement must succeed
expect_ok() {
    local out; out=$(sql "$2"); local rc=$?
    if (( rc == 0 )); then return 0; fi
    bad "$1" "statement failed: $out"; return 1
}
# expect_err <case> <sql>: statement must fail
expect_err() {
    local out; out=$(sql "$2"); local rc=$?
    if (( rc != 0 )); then return 0; fi
    bad "$1" "statement unexpectedly succeeded"; return 1
}
table_exists() { [[ $(sql "select count(*) from comdb2_tables where tablename='$1'") == 1 ]]; }
is_tpt() { [[ $(sql "select period||','||retention from comdb2_timepartitions where name='$1'") == "daily,2" ]]; }
is_manual() { [[ $(sql "select period||','||retention from comdb2_timepartitions where name='$1'") == "manual,2" ]]; }
# the TPT's view accepts a row and returns it
rows_work() {
    sql "insert into $1(id, ev) values (1, 'x')" > /dev/null &&
    [[ $(sql "select ev from $1 where id=1") == x ]]
}
# Full read/write round trip through the table: catches a csc2 block cut in the wrong place,
# which can still create a table, just with the wrong schema.
usable() {
    local t=$1
    sql "insert into $t(id, ev) values (11, 'a')" > /dev/null &&
    [[ $(sql "select ev from $t where id=11") == a ]] &&
    sql "update $t set ev='b' where id=11" > /dev/null &&
    [[ $(sql "select ev from $t where id=11") == b ]] &&
    sql "insert into $t values (12, 'c')" > /dev/null &&
    [[ $(sql "select count(*) from $t where id in (11, 12)") == 2 ]] &&
    sql "delete from $t where id in (11, 12)" > /dev/null &&
    [[ $(sql "select count(*) from $t where id in (11, 12)") == 0 ]]
}
# the dbstore="{" default reached csc2 intact
default_is_brace() {
    sql "insert into $1(id) values (13)" > /dev/null &&
    [[ $(sql "select ev from $1 where id=13") == "{" ]]
}
no_object() {
    [[ $(sql "select count(*) from comdb2_tables where tablename='$1'") == 0 &&
       $(sql "select count(*) from comdb2_timepartitions where name='$1'") == 0 ]]
}
check() { local c=$1; shift; if "$@"; then ok "$c"; else bad "$c" "check '$*' failed"; fi; }

group_regress() {
    echo "[regress]"
    expect_ok r_column_tpt "CREATE TABLE r_col (id INT PRIMARY KEY, ev CSTRING(16)) $TPT" &&
        check r_column_tpt is_tpt r_col
    expect_ok r_csc2_plain "CREATE TABLE r_plain $CSC2" &&
        check r_csc2_plain table_exists r_plain
    expect_ok r_csc2_options "CREATE TABLE r_opts OPTIONS REC NONE, ODH ON $CSC2" &&
        check r_csc2_options table_exists r_opts
    # Unbalanced braces inside comments and strings are accepted today.
    expect_ok r_line_comment_brace "CREATE TABLE r_lc {schema { int id // old: { int id, int x
cstring ev[16] } keys { \"PK\" = id }}" && check r_line_comment_brace table_exists r_lc
    expect_ok r_block_comment_brace "CREATE TABLE r_bc {schema { int id /* TODO: } */ cstring ev[16] } keys { \"PK\" = id }}" &&
        check r_block_comment_brace table_exists r_bc
    expect_ok r_string_brace "CREATE TABLE r_str {schema { int id cstring ev[16] dbstore=\"{\" } keys { \"PK\" = id }}" &&
        check r_string_brace table_exists r_str
    expect_ok r_where_brace "CREATE TABLE r_wh {schema { int id cstring ev[16] } keys { \"PK\" = id  \"EV\" = ev {where ev = '}'} }}" &&
        check r_where_brace table_exists r_wh
    expect_ok r_alter_csc2 "ALTER TABLE r_plain {schema { int id cstring ev[16] int extra null=yes } keys { \"PK\" = id }}" &&
        check r_alter_csc2 eval "[[ \$(sql \"select count(*) from comdb2_columns where tablename='r_plain' and columnname='extra'\") == 1 ]]"
    expect_ok r_dryrun_csc2 "DRYRUN CREATE TABLE r_dry $CSC2" &&
        check r_dryrun_csc2 no_object r_dry
    expect_err r_trailing_garbage "CREATE TABLE r_junk $CSC2 junk" &&
        check r_trailing_garbage no_object r_junk
    expect_ok r_two_step "CREATE TABLE r_two $CSC2" &&
        expect_ok r_two_step "ALTER TABLE r_two $TPT" &&
        check r_two_step is_tpt r_two
}

group_before() {
    echo "[before]"
    expect_ok b_tpt "CREATE TABLE b_tpt $TPT $CSC2" &&
        check b_tpt is_tpt b_tpt && check b_tpt_rows rows_work b_tpt && check b_tpt_usable usable b_tpt
    expect_err b_bad_spec_atomic "CREATE TABLE b_bad $BADTPT $CSC2" &&
        check b_bad_spec_atomic no_object b_bad
    expect_ok b_manual "CREATE TABLE b_man PARTITIONED BY MANUAL RETENTION 2 START 1 $CSC2" &&
        check b_manual is_manual b_man && check b_manual_usable usable b_man
    expect_ok b_options_then_tpt "CREATE TABLE b_opt OPTIONS REC NONE $TPT $CSC2" &&
        check b_options_then_tpt is_tpt b_opt && check b_options_then_tpt_usable usable b_opt
    expect_ok b_comment_brace "CREATE TABLE b_lc $TPT {schema { int id // old: { int id
cstring ev[16] } keys { \"PK\" = id }}" && check b_comment_brace is_tpt b_lc && check b_comment_brace_usable usable b_lc
    expect_ok b_if_not_exists "CREATE TABLE IF NOT EXISTS b_tpt $TPT $CSC2" &&
        check b_if_not_exists is_tpt b_tpt
    expect_err b_exists "CREATE TABLE b_tpt $TPT $CSC2" && ok b_exists
    expect_ok b_dryrun "DRYRUN CREATE TABLE b_dry $TPT $CSC2" &&
        check b_dryrun no_object b_dry
    # The plain csc2 create still works after a partitioned one in this session.
    expect_ok b_then_plain "CREATE TABLE b_plain $CSC2" &&
        check b_then_plain table_exists b_plain
}

group_after() {
    echo "[after]"
    expect_ok a_tpt "CREATE TABLE a_tpt $CSC2 $TPT" &&
        check a_tpt is_tpt a_tpt && check a_tpt_rows rows_work a_tpt && check a_tpt_usable usable a_tpt
    expect_err a_bad_spec_atomic "CREATE TABLE a_bad $CSC2 $BADTPT" &&
        check a_bad_spec_atomic no_object a_bad
    expect_ok a_manual "CREATE TABLE a_man $CSC2 PARTITIONED BY MANUAL RETENTION 2 START 1" &&
        check a_manual is_manual a_man && check a_manual_usable usable a_man
    expect_ok a_options_after "CREATE TABLE a_opt $CSC2 OPTIONS REC NONE" &&
        check a_options_after table_exists a_opt && check a_options_after_usable usable a_opt
    expect_ok a_line_comment_brace "CREATE TABLE a_lc {schema { int id // old: { int id
cstring ev[16] } keys { \"PK\" = id }} $TPT" && check a_line_comment_brace is_tpt a_lc && check a_line_comment_brace_usable usable a_lc
    expect_ok a_block_comment_brace "CREATE TABLE a_bc {schema { int id /* } */ cstring ev[16] } keys { \"PK\" = id }} $TPT" &&
        check a_block_comment_brace is_tpt a_bc && check a_block_comment_brace_usable usable a_bc
    expect_ok a_string_brace "CREATE TABLE a_str {schema { int id cstring ev[16] dbstore=\"{\" } keys { \"PK\" = id }} $TPT" &&
        check a_string_brace is_tpt a_str && check a_string_brace_usable usable a_str && check a_string_brace_default default_is_brace a_str
    expect_ok a_where_brace "CREATE TABLE a_wh {schema { int id cstring ev[16] } keys { \"PK\" = id  \"EV\" = ev {where ev = '}'} }} $TPT" &&
        check a_where_brace is_tpt a_wh && check a_where_brace_usable usable a_wh
    expect_ok a_dryrun "DRYRUN CREATE TABLE a_dry $CSC2 $TPT" &&
        check a_dryrun no_object a_dry
    expect_ok a_then_plain "CREATE TABLE a_plain $CSC2" &&
        check a_then_plain table_exists a_plain
    expect_ok a_comment_json "CREATE TABLE a_cj $CSC2 $TPT -- example json { \"a\": 1 }" &&
        check a_comment_json is_tpt a_cj && check a_comment_json_usable usable a_cj
}

group_ws() {
    echo "[ws]"
    local T=$'\t' CR=$'\r' NL=$'\n'
    # tabs, CRLF, blank lines, spaces before and between closing braces
    expect_ok w_mixed "CREATE TABLE w_mix {${NL}${NL}${T}schema${T}{${CR}${NL}  ${T}int   id${CR}${NL}${NL}${NL}${T}${T}cstring${T}ev[16]   ${NL}   }   ${NL}${T}keys${T}{ \"PK\"${T}=${T}id ${NL}} ${T} ${NL}${NL}   }${T}${CR}${NL}  $TPT" &&
        check w_mixed is_tpt w_mix && check w_mixed_usable usable w_mix
    # no whitespace at all around the block
    expect_ok w_tight "CREATE TABLE w_tight{schema{int id cstring ev[16]}keys{\"PK\"=id}}$TPT" &&
        check w_tight is_tpt w_tight && check w_tight_usable usable w_tight
    # dbstore and constraints take macclex's unput() path; whitespace after each
    expect_ok w_unput "CREATE TABLE w_un {schema { int id ${T} cstring ev[16] dbstore=\"{\"${T}${NL}  null=yes   ${NL} } keys { \"PK\" = id } constraints ${T}{ }${T}${NL}  }  $TPT" &&
        check w_unput is_tpt w_un && check w_unput_usable usable w_un && check w_unput_default default_is_brace w_un
    # multibyte UTF-8 inside comments, and a long run of whitespace (> 16 KB, flex's default buffer)
    local pad; pad=$(printf ' %.0s' $(seq 20000))
    expect_ok w_long "CREATE TABLE w_long {schema { int id /* héllo — } */ cstring ev[16] // ✓ {${NL}${pad}} keys { \"PK\" = id }${pad}}${pad}$TPT" &&
        check w_long is_tpt w_long && check w_long_usable usable w_long
}

start_db
for g in $GROUPS_TO_RUN; do s=$(date +%s%N); "group_$g"; echo "  [$g took $(( ($(date +%s%N) - s) / 1000000 )) ms]"; done
echo "TOTAL pass=$pass fail=$fail"
(( fail == 0 )) || { printf '  failed: %s\n' "${failed[@]}"; exit 1; }
