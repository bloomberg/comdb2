# NOTES

## Setup

* To get the current and latest versions of stock SQLite:

  ```bash
  git clone https://github.com/sqlite/sqlite.git sqlite-3.28.0
  rm -rf sqlite-3.51.2
  cp -R sqlite-3.28.0 sqlite-3.51.2
  (cd sqlite-3.28.0 && git checkout version-3.28.0)
  (cd sqlite-3.51.2 && git checkout version-3.51.2)
  ```

* To apply upstream changes to a file:

  ```bash
  export file=src/select.c
  diff3 -m $file sqlite-3.28.0/$file sqlite-3.51.2/$file > $file.merged

  # Claude suggests that "git merge-file" creates fewer spurious conflicts.
  git merge-file --stdout --quiet --diff3 $file sqlite-3.28.0/$file sqlite-3.51.2/$file > $file.merged
  ```

  Fix merge conflicts.

* Replace current file with merged:

  ```bash
  rm -f $file.patch $file.md && mv $file.merged $file
  ```

## Prompts

* Initial context:

  ```text
  I'm upgrading SQLite in comdb2 from 3.28.0 to 3.51.2. Relevant paths:
  `sqlite/sqlite-3.28.0/` and `sqlite/sqlite-3.51.2/` are clean upstream SQLite
  checkouts; current comdb2 code is under `sqlite/`; build/reachability clues
  include `sqlite/definitions.cmake`, `SQLITE_BUILDING_FOR_COMDB2`, git history,
  and references in the repo.

  When I ask questions, use those sources first: compare upstream versions,
  check comdb2 diffs/history, and distinguish compiled/reachable code from dead
  or excluded code. Do not assume comdb2 patches are obsolete or invent
  rationale; clearly separate evidence, inference, and uncertainty.
  ```

## Hazards

Problems that won't show up as a merge conflict or a compiler error. A merge
can finish cleanly and still break one of these.

- **When upgrading, check `OP_MakeRecord`'s `#else` half for changes that
  `sqlite3VdbeSerialType()` / `sqlite3VdbeSerialPut()` in `db/sqlglue.c` also
  need.**

  Upstream copied these two functions' logic straight into `OP_MakeRecord`.
  We still need the functions, because code in `db/` builds records outside
  the VDBE, so we keep our own copies in `db/sqlglue.c` and have
  `OP_MakeRecord` call them. When upstream changes how it encodes records
  (3.51, for example, added `MEM_IntReal`), the change lands in the `#else`
  half of `OP_MakeRecord` without any merge conflict, and nothing makes us
  copy it into our functions. Compare the `#else` half with the previous
  version on every upgrade.

- **When upgrading, regenerate the stock token list at the top of
  `parse.y`'s grammar from the new version's `parse.h`.**

  Lemon numbers each token by where it first appears in `parse.y`, and
  SQLite's C code depends on those numbers: the comparison operators share
  numbers with jump opcodes, some tokens are stored in one-byte fields, and
  the tokenizer treats every token from `TK_WINDOW` up as special. comdb2's
  rules replace or come before many of SQLite's, which would shift those
  numbers. So a comdb2-only `%token` line lists all of SQLite's tokens in
  SQLite's own order, and comdb2's tokens are numbered after them. If an
  upgrade adds, removes or reorders a SQLite token and the list isn't
  regenerated, SQLite's tokens get the wrong numbers, and the merge still
  goes through without a conflict. The result might be a failed assert, or
  it might be a silent wrong result. Build the new version's `parse.h` with
  lemon and copy its `TK_` names, in order, from `SEMI` to `QNUMBER` into
  the list. The build guard in `parse.y` checks only that comdb2's `TO_*`
  tokens follow the list and fit in a byte. Nothing in the build checks the
  list against SQLite's own order.

- **When upgrading, check the constant that `wherePathSolver()` adds to the
  cost of a plan that sorts, and set `gbl_sqlite_sorterpenalty`'s default in
  `db/db_tunables.c` to match.**

  The `sqlsorterpenalty` tunable replaces that constant, so that the query
  planner's preference for plans that avoid a sort can be tuned. Upstream
  changes the constant without touching the line we patched, so the merge
  keeps our tunable and its old default with no conflict. SQLite 3.28 added
  5 and 3.51 adds 3; with the default still at 5, every plan that sorts cost
  2 more than 3.51 intends, and `yast`'s `wherelimit3` walked a whole index
  in ORDER BY order instead of searching another index and sorting a few
  rows. Nothing fails to build, and only tests that pin a plan notice.

## Cherry-picked patches

These are patches we cherry-picked that seem to have shifted around or been
updated in latest SQLite. During merge, preference was given to incoming
changes, so need to be wary whether these optimizations / bug-fixes still work.

I started tracking this when I got to more important files (`where.c`,
`select.c`), so it's not comprehensive.

* `0b4e056d5`:

  ```md
  Patch from Richard which addresses the unnecessary btree hits for OP_NoHope
  ```

* `2e54f2247`:

  ```md
  The OP_SeekScan opcode works, but using it requires disabling the IN-earlyout
  optimization because the OP_IfNoHope opcode might move the cursor.
  ```

* `807c5cb81`:

  ```md
  Cherrypick SQLite window function fix {173629165}
  ```

* `c536ee2a6`

  ```md
  Port sqlite 1f97086d
  ```

* `a837502df`

  ```md
  sqlite: Cherry-pick upstream 3.28 fixes
  
  * Remove two incorrect assert() statements from the logic used to derive
    column names and types from subqueries. This allows the SQL associated with
    CVE-2020-1387 (ticket [c8d3b9f0a750a529]) to be tested.
  
  * Fix a defect in the query-flattener optimization identified by ticket
    [8f157e8010b22af0]. This fix is associated with CVE-2020-15358.
  ```

* `da7576559c`:

  ```md
  Fix SQLite cost estimate
  
  This is a cherry-pick from SQLite (https://www.sqlite.org/src/info/c7b34930e27597e7).
  
  (DRQS 166741103)
  ```

* `cf92790ff`:

  ```md
  Cherrypick of SQLite 3.28 branch performance enhancement [263293f1e6db2603]:
  Minor tweaks to query planning weights so that when STAT4 is enabled and
  functioning, a full table scan is more likely to be selected if that seems
  like the fastest solution. Only do this when STAT4 info is available because
  an error has a large potential downside.
  ```

* `d1642188f9`:

  ```md
  {174271358} sqlite: Query planner interstage heuristic
  
  https://www.sqlite.org/src/info/74b247d958d74782
  Add a heuristic in between the two solver() passes of the query planner that
  tries to prevent a very slow query plan in cases where the output row count
  estimate is imprecise.
  
  https://www.sqlite.org/src/info/357d9513d2bd13c4
  Fix typos in comments.  Provided ".wheretrace" debugging output for the
  interstage heuristic module.  Do omit automatic index loops in the
  interstage heuristic.
  
  Port whereN.test to Comdb2
  ```

* `6afa709ac`:

  ```md
  Revisiting the IN-scan optimization to try to fix it .. (#1)

  From 68cf0ace3d160c8b3c12ee692c337f0d47e079d7 Mon Sep 17 00:00:00 2001
  From: drh <drh@noemail.net>
  Date: Mon, 28 Sep 2020 19:51:54 +0000
  Subject: [PATCH] Revisiting the IN-scan optimization to try to fix it for the
   corner case where the statistics deceive the query planner into using a scan
   when an indexed lookup would be better.  This check-in changes the code
   generation to do the IN-scan using a new OP_SeekScan opcode.  That new opcode
   is designed to abandon the scan and fall back to a seek if it doesn't find a
   match quickly enough.  For this work-in-progress check-in, OP_SeekScan is
   still a no-op and OP_SeekGE still ends up doing all the work.
  ```

* `52a70498d`:

  ```md
  Cherry-pick SQLite's update/delete optimization
    
  https://sqlite.org/src/info/0ecda433718f0bc9
  ```

* `5dc0b6b3b`:

  ```md
  Fix a problem where the loop for the RHS of a LEFT JOIN uses .. (#2)
  
  From 74ebaadcdd8b1058bbc80bf61334fe09da1c64b5 Mon Sep 17 00:00:00 2001
  From: dan <dan@noemail.net>
  Date: Sat, 4 Jan 2020 16:55:57 +0000
  Subject: [PATCH] Fix a problem where the loop for the RHS of a LEFT JOIN uses
   values from an IN() clause as the second or subsequent field of an index.
  ```

* `7d7d64e1e`:

  ```md
  At the end of the right-hand table loop of a LEFT JOIN that uses an IN (#3)
  
  commit 14c98a4f4016bb60679535e3d2d9fe6c49bfe04a (HEAD)
  Author: drh <drh@noemail.net>
  Date:   Mon Mar 16 03:07:53 2020 +0000
  
      At the end of the right-hand table loop of a LEFT JOIN that uses an IN
      operator in the ON clause, put the OP_IfNoHope operator after the
      OP_IfNotOpen operator, not before, to avoid a (harmless) uninitialized
      register reference.  Ticket [82b588d342d515d1]
  ```

* `b99ed20ce`:

  ```md
  sqlite: If a query uses an index where one or more of the columns of the
  index is an expression and if the corresponding expression is used elsewhere
  in the query, then strive to read the value of the expression out of the
  index, rather than recomputing it.  This is the "Indexed Expression
  Optimizations".

  https://www.sqlite.org/src/info/3da1032878bdc93f
  ```

* `fac6d216b`:

  ```md
  {173287389} sqlite: Fix subquery

  Ensure that when an ephemeral cursor is reopened with a second
  invocation of to OP_OpenEphemeral, the sequence counter is reset and the
  cache marked as stale. Fix for [9cdc5c46]. (Leaf check-in: d4bfa8d2
  user: drh tags: branch-3.28)

  https://www.sqlite.org/src/info/d4bfa8d21a3eb8eb
  ```

  3.51 has this fix in `OP_OpenEphemeral`, so the merge took upstream's code.
  DRQS 173287389 has the query shape that hit the bug. The commit also added
  `tests/yast.test/subquery.test` and `subquery2.test`.

## Upstream Bugs

- **Link error**: `os_unix.c` calls `unixDescribeShm()` whenever `SQLITE_DEBUG` is defined, but defines it only without `SQLITE_OMIT_WAL`, so our build fails to link; we guard the call under `SQLITE_BUILDING_FOR_COMDB2` (unfixed as of 3.53.4 and trunk on 2026-10-01).
- **Compile-time warning**: `expr.c` declares `pCol` in `sqlite3ExprCodeGetColumnOfTable()` unconditionally but uses it only without `SQLITE_OMIT_GENERATED_COLUMNS`, so our build warns "unused variable", which fails the RelWithDebInfo build because it adds `-Werror`; we skip the declaration when both `SQLITE_BUILDING_FOR_COMDB2` and `SQLITE_OMIT_GENERATED_COLUMNS` are defined (unfixed as of 3.55.0 and trunk on 2026-12-09).
- **Bare `generate_series` with LIMIT fails** (not yet reported to SQLite): when `ZERO_ARGUMENT_GENERATE_SERIES` is defined, `select value from generate_series limit 3` fails with "generate_series.xBestIndex malfunction". In `seriesBestIndex()` in `ext/misc/series.c`, the check that drops OFFSET when there is no LIMIT tests `aIdx[3]==0` and sets `aIdx[4] = 0`, but unused `aIdx` slots are -1. With no start argument, the LIMIT is constraint 0, so the check fires even though there is a LIMIT, and constraint 0 gets two argument slots. We test `aIdx[3]<0` and set `aIdx[4] = -1` under `SQLITE_BUILDING_FOR_COMDB2` (unfixed as of 3.51.2 and trunk on 2026-12-11).

## Bugs on main

Bugs found during the upgrade that also exist on `main`. Each fix deserves
its own PR against `main`; none has been opened yet.

- **ANALYZE writes no stat4 samples with `analyze_empty_tables` on**: with the
  tunable on, ANALYZE rewinds the index cursor to check for an empty index
  before collecting stat4 samples. `sampler_first()` in `bdb/summarize.c` kept
  the last key from the previous pass, so after the rewind it skipped every
  page and reported end of file. Every index looked empty and got no stat4
  samples. Fixed on `sqlite-wip` by "fix: let ANALYZE rewind its sampled index
  cursor", which applies to `main` as is; `tests/analyze.test/t17_01.req`
  covers it.
- **`put skipscan` doesn't reach every SQL thread**: only `reload_analyze()`
  re-reads `disableskipscan` from llmeta, and only for a thread whose analyze
  gen is older than the global one. A thread that opened its engine in
  `prepare_engine()` after the gen bump took the new gen, loaded stats with
  the node's old flag, and never reloaded. A node could keep using skip-scan
  indefinitely, which is why `skipscan` failed on main and was quarantined
  until 2026-12-01. Fixed on `sqlite-wip` by "fix: refresh disableskipscan
  before a SQL thread opens its engine", which applies to `main` as is;
  `tests/skipscan.test` now checks every node right after each put.
- **2PC DDL waits for durability without the bdb read lock**: after the
  coordinator of a distributed `CREATE TABLE` commits,
  `disttxn_ddl_committed()` in `db/toblock.c` waits for the commit to become
  durable on the block processor thread, which doesn't hold the bdb read lock.
  A Debug build asserts in `bdb_block_durable()`, so `remotecreate_2pc` failed
  on `sqlite-wip`; main's RelWithDebInfo CI compiles the assert out. Fixed on
  `sqlite-wip` by `5d940aa33`, which takes the read lock around the wait, and
  on `main` by #6568 (`437dad5f9`). `remotecreate_2pc` passed in RoboRivers run
  6873 on `7bea00b06`. Test 25 (`test_scabort_cancels_participant`) still
  fails in local single-node runs, where a restarted participant can't
  register with portmux; nobody is looking into it.

## TODO

### Before #6341 merges

These block merging the upgrade into `main`. The last one is in other
repositories, which have to change when the upgrade ships.

- **TODO**: Build RelWithDebInfo with `-Werror` again just before merging.
  The root `CMakeLists.txt` adds `-Wall -Werror` to every build type except
  Debug, so CI on `sqlite-wip`, which defaults to Debug, doesn't catch new
  warnings. At `de708d9d7` (2026-12-11), `all` and `test-tools` built with no
  warnings under gcc 13.3.1 and clang 21.1.2 with `-DCOMDB2_TEST=1`, the same
  as `main`.

- **TODO** (needs research): Make yast's EXPLAIN QUERY PLAN checks pass on
  release builds too. Choose an approach before fixing anything; the options
  below are candidates, not a decision. `sqlite-wip` keeps Debug as its
  default build type until this is settled, and making RelWithDebInfo the
  default again comes after it.

  On `sqlite-wip`, `yast` passes on Debug but fails 25 EXPLAIN QUERY PLAN
  cases on RelWithDebInfo: index6-2.103eqp, 2.104eqp and 10.3eqp;
  index7-2.103eqp and 2.104eqp; indexexpr1-250eqp; orderby5 1.2.2, 1.2.3,
  1.7, 2.1b, 2.2, 2.5, 2.6 and 2.7; where2-4.4, 4.5 and 4.7; where3-4.0 to
  4.2 and 5.0 to 5.3; and where9-5.1. CI builds `sqlite-wip` as Debug, so
  RoboRivers doesn't see it.
  Only the node ids differ. Plans, indexes, row estimates and temp b-trees
  are the same in both builds.

  The ids are opcode addresses. 3.51's `sqlite3VdbeReleaseRegisters()` emits
  `OP_ReleaseReg` only under `SQLITE_DEBUG`, which we define only for Debug
  builds, so every id after the first one is higher on Debug. 3.28 had no such
  opcode, so the ids matched on `main`, which passes on both build types.
  `7f8c9c1fb` refreshed the expectations on Debug, so they hold the debug-only
  ids. Release builds show the ids users see. Setting
  `SQLITE_ReleaseReg` in `dbOptFlags` on a Debug build produced the release
  output exactly, so nothing else (such as `SQLITE_UNTESTABLE`, which only
  release builds set) differs. The `xx` in these expectations masks the
  `notused` cost column, not the id.

  How upstream does it: its tests never compare node ids. 3.51.2's `test/`
  checks plans in three ways:
  - `do_eqp_test` with a `QUERY PLAN` tree. `query_plan_graph` uses id and
    parent only to build the tree, then prints the details without them
    (where9-5.1, where3-5.0a).
  - A regex on the plan text: index6-2.103eqp is `{/.*INDEX t2a2.*/}`,
    index6-10.3eqp is `{~/USING INDEX t10x/}`, and orderby5 1.2.x are
    `{/B-TREE/}` or `{~/B-TREE/}`.
  - Disabling a case that no longer applies: where3-4.0 to 4.2 sit in
    `if 0 { # Query planner no longer does this`.

  Our copies replaced many of these with the full raw output, ids included,
  and kept upstream's assertion as a comment below it (for example
  `#{/.*INDEX t2a2.*/}` after index6-2.103eqp). That's probably because our
  index names are mangled (`$T2A2_49F2A39`), so upstream's regexes don't
  match, and to pin the `(~N rows)` estimates. `tester.tcl` already supports
  `/re/`, `~/re/` and `QUERY PLAN` trees, and over 40 yast cases use them.

  Adopting upstream's assertions for the 25 cases (regexes rewritten for our
  index names, trees where upstream uses trees, where3-4.x disabled or turned
  into regexes):
  - For: it matches what upstream checks, which is yast's purpose; it works
    on every build type and survives future debug-only opcodes; Debug keeps
    `OP_ReleaseReg`'s register checks; and only the 25 failing cases change.
  - Against: it stops checking what upstream doesn't, such as the exact row
    estimates (index6/7-2.103 and 2.104 pin `~10`, which `7f8c9c1fb` chose
    deliberately) and the tree shape in the regex cases. Our
    `query_plan_graph` also drops `(~N rows)` from tree output. Each case
    needs hand conversion.

  Two other fixes were tested and pass full `yast` and
  `yast_stat4scan_generated` on Debug and RelWithDebInfo. They were tested on
  local branches based on `d0613d766`, single-node inside a cdb2cluster
  container, with `LANG=C.UTF-8`:
  - Turn off `OP_ReleaseReg` (branch `bob-yast-release`, `532f6ea27`): set
    `db->dbOptFlags |= SQLITE_ReleaseReg` in `openDatabase()` next to the
    `SQLITE_BloomFilter` override, and move the 25 expectations to the
    release ids. It's the smallest change (+29/-25), but Debug builds lose
    the check for misused registers. `explain`, `sqlite_upgrade_regressions`,
    `basic`, `partial_datacopy`, `bind_query_plan` and `cdb2api` still pass.
  - Number the nodes by position (branch `bob-yast-release-b`, `b0ce00f40`):
    `grab_cdb2_value` in `tester.tcl` reports the id and parent columns of a
    4-column `id parent notused detail` result as 1, 2, 3... in the order
    the nodes appear. It changes only tests, keeps the tree shape and row
    estimates, and survives future debug-only opcodes. But it's
    comdb2-specific and rewrites 68 expectations in 11 files.

  Run yast with `LANG=C.UTF-8`. Otherwise tclsh reads the test files as
  Latin-1, and `regexp1-2.20` to `2.22` and `3.1` fail on every build type.

- **TODO** (parked): Decide how a reader releases its page locks once a scan
  has ended, now that SQLite no longer closes the scan's cursors early. Not
  being worked on yet; measure how much longer writers wait (`sqlite-wip`
  against `main` on the same workload) before choosing an option.

  3.28 had a compile-time option, `SQLITE_ENABLE_EARLY_CURSOR_CLOSE`, that made
  `sqlite3WhereEnd()` close each scan cursor as soon as its loop finished.
  comdb2 built with it, and comdb2's `sqlite3BtreeCloseCursor()` drops the
  cursor's page lock, so a query that scans and then sorts held no page locks
  during the sort or while it returned rows. Upstream removed the option in
  3.39.0 (`a76ac88a`, the RIGHT JOIN work, with no reason given), and we have
  dropped the flag. In 3.51 the cursors stay open until the statement ends.

  During a sort this is already handled: `comdb2_sort_release_check()` drops
  page locks if a writer is waiting. While sorted rows are returned to a fast
  client, nothing releases them: reading sorter output moves no btree cursor,
  `sql_release_locks_on_emit_row` is off by default, and the slow-reader path
  only runs when the socket blocks. A writer that wants one of those pages
  waits until the query ends. Plans that never closed early on 3.28, such as
  MULTI-INDEX OR, already behaved this way.

  Options being weighed:
  - Restore the deleted block in `sqlite3WhereEnd()`. This is a local SQLite
    patch, and in 3.51 it closes left-side cursors that the RIGHT JOIN
    post-processing then uses. It only works because `OP_NullRow` reopens a
    closed cursor, so it would have to be skipped for queries with a RIGHT
    JOIN (`JT_LTORJ`).
  - Check for a page-lock waiter while sorted rows are read out, reusing
    `comdb2_sort_release_check()`.
  - Check for a page-lock waiter whenever a row is emitted, releasing page
    locks only.
  - Release page locks when a scan reaches its end. Page-lock cursors cannot
    be released one at a time, so this would need a new bdb call.

  First measure how long a writer actually waits, both during the sort and
  while rows are returned, on main, on `sqlite-wip`, and with each option.
  Earlier measurements only showed whether the lock was held, with no writer
  waiting. `sql_cost` also changed when the early close went away, because
  comdb2 lists cost lines in the order cursors close.

### After #6341 merges

None of these block the merge. Some are checks that can be done at any
time now that the tree builds; others are cleanups or design work for later.

- **TODO**: Simplify our copies of `sqlite3VdbeSerialType()` /
  `sqlite3VdbeSerialPut()` in `db/sqlglue.c`.

  In a comdb2 build, `OP_MakeRecord` is the only code in SQLite that picks
  serial types, and it goes through our copies. Our copies always store
  integers as 8 bytes, so serial types 1-5, 8 and 9 (the shorter integer
  encodings) should never come up. If that's true, most of the code in both
  functions can go, and they no longer need to match upstream's layout.
  Confirm it with a `default:` case that asserts, then run the tests.

  Rename them to `comdb2SerialType()` / `comdb2SerialPut()` at the same time.
  They only kept the SQLite names so we didn't have to change the callers in
  `db/sqlglue.c`, `db/fdb_bend.c`, `db/fdb_fend.c` and `db/sqlmaster.c` before
  we could test anything.

- **TODO**: Check that `typessql` is still skipped for statements that call a
  scalar function (see `tests/typessql.test` and the fix in `4c00fcf29`).

  `db/sqlinterfaces.c` skips `typessql_initialize()` when `Vdbe.hasScalarFunc`
  is set. Upstream deleted the code block that used to set it, so we moved our
  call to just before `sqlite3VdbeAddFunctionCall()` in the `TK_FUNCTION` case
  of `expr.c`. That's where the flag was set before. Confirm it with a
  statement that calls a scalar function, such as the ones in
  `tests/typessql.test`.

- **TODO**: Check whether the `sqlite3MemCompare()` `MEM_Small` fix changes the
  expected output of any test.

  Comparing a `float` column with a string or blob that isn't a number used to
  return an arbitrary result. It now sorts the way upstream does (numbers
  before text and blobs). Any test whose expected output recorded the old
  result will now fail. Look for such failures in the RoboRivers runs of
  `sqlite-wip`.

- **TODO**: Build SQLite as the amalgamation, and benchmark the workloads that
  lose inlining.

  Upstream builds a single `sqlite3.c` from `src/*.c` with
  `tool/mksqlite3c.tcl`. We compile each file separately instead, and we
  make up for the lost inlining with `tool/mkvdbeauxinlines.tcl`, which
  copies the comparison code from `vdbeaux.c` into `serialget.c`,
  `memcompare.c` and `vdbecompare.c` for other files to `#include`. With the
  amalgamation, we can delete the script, the `START_INLINE_*`/`END_INLINE_*`
  markers in `vdbeaux.c`, the `#include`s of the generated files (in
  `expr.c`, `analyze.c`, `vdbesort.c`, `vdbemem.c`, `vdbe.c`, `where.c`,
  `func.c`, `db/sqlglue.c` and `db/dohsql.c`), and their rules in
  `CMakeLists.txt`.

  One thing to watch: the amalgamation defines `SQLITE_PRIVATE` as `static`
  unless it is already defined, but `db/` and `ext/comdb2` call many
  `SQLITE_PRIVATE` functions. We will have to define it as empty.

  See the `sqlite3IntFloatCompare()` DECISION under `vdbeaux.c` for why the
  callers in `db/` probably won't miss the inlining. Compare three builds
  (before the `sqlite3IntFloatCompare()` change, after it, and with the
  amalgamation) on workloads like these:

  - Mixed integer and real comparisons (what the `sqlite3IntFloatCompare()`
    change affects): `WHERE intcol < 1.5` over a large table without an
    index, a seek on an integer index with a real key, and `ORDER BY` on a
    column that holds both integers and reals.
  - Temp-table sorts and lookups, the one real hot loop in `db/`: `ORDER BY`
    or `GROUP BY` on a column without an index, `SELECT DISTINCT`, `UNION`,
    large `IN (...)` lists, and subqueries or joins that build a temporary
    index. Use a large table with multi-column keys, so every comparison has
    to unpack a record.
  - Seeks with a truncated key: find-by-truncate turned on, and an equality
    or range lookup on an indexed string column with a search string longer
    than the column, over many rows that share the same prefix.
  - Parallel `UNION ALL` with `ORDER BY` (`db/dohsql.c`), with several
    shards and many rows each.
  - Remote-table seeks (`cursor_find_remote()`), only to confirm there is no
    difference, since the network should dominate.

  If the `db/` callers do turn out to matter, link-time optimisation can
  inline across files: `-flto` with gcc on Linux, and `-xipo=2` together
  with `-xipo_archive=readonly` with Studio `cc` on Solaris. gcc's `-flto`
  doesn't work on Solaris, because the Solaris linker has no LTO plugin.

- **TODO**: Fix this parallel `UNION ALL` through an fdb alias:

  ```sql
  PUT ALIAS foo 'db2.realtable'
  SELECT a FROM foo WHERE a > 0 UNION ALL SELECT a FROM foo WHERE a <= 0
  ```

  Parallel SQL runs each branch from text that `db/dohast.c` generates, such
  as `SELECT "realtable"."a" FROM "foo" WHERE ("realtable"."a" > 0)`, which
  should fail with "no such column". `sqlite_struct_to_string()` writes the
  FROM term from the table name that the user typed, but column references
  from the real table name (`pSTab->zName`, in `sqlite3ExprDescribe_inner()`
  in `expr.c`).

  Not yet reproduced, and 3.28 had the same bug. The likely fix is to write
  `"db2"."realtable" as "foo"`, as we now do for views. Add a `UNION ALL`
  case to `tests/alias.test`.

- **TODO**: Check the comdb2 code in `db/` that tests `MEM_Int` but not
  `MEM_IntReal`.

  ```sql
  CREATE TABLE t(r REAL);
  INSERT INTO t VALUES(1);
  ```

  Since 3.51, the `1` gets the flag `MEM_IntReal` instead of `MEM_Real`
  (OP_Affinity sets it). That flag is separate from `MEM_Int`, so
  `flags & MEM_Int` is false. Comdb2 never stores values as `MEM_IntReal`,
  so anything that reads values from a record is safe. A site is at risk
  only if it is handed a `Mem` straight from the VDBE. If one is, read the
  value as an integer.

- **TODO**: Add a `tests/upsert.test` case for `ON CONFLICT DO UPDATE` without a conflict target, which 3.51 added and 3.28 rejected: `INSERT INTO t1 VALUES(1, 'a') ON CONFLICT DO UPDATE SET b = 'b'`.

- **TODO**: Give `SQLITE_NEXTSEQ` (`(SQLITE_MAX_U32-2)`, a u64) a value that fits in the `int` that `sqlite3_value_type()` returns, and drop the `(int)` casts in `func.c` and `db/sqlinterfaces.c`.

- **TODO**: Make `get_one_explain_line()` in `db/sqlexplain.c` describe every 3.51 opcode and P5 flag; it misses `OP_ElseEq` and the `SQLITE_NULLEQ`/`SQLITE_NOTNULL` comparison flags, among others.

- **TODO**: Implement `sqlite3BtreeIsEmpty()` in `db/sqlglue.c` without a recorded seek, so `OP_IfEmpty` can skip empty inner tables of 3+-way joins and empty EXCEPT/INTERSECT left-hand sides; the stub always answers "not empty".

- **TODO**: Add a test to `tests/nextsequence.test` that checks `831363a46` hasn't regressed. That commit stopped the comparison opcodes from cutting `Mem.flags` down to u16. If they do it again, this reproducer from its commit message asserts in `sqlite3VdbeSerialType()` on a Debug build:

  ```sql
  create table t { schema { int a longlong b dbstore=nextsequence }
                   keys { "b" = b { where b > 50 } } }$$
  insert into t(a) values(1)
  ```

- **TODO**: After the upgrade lands on main, remove the `SQLITE_INNOCUOUS` shim near the top of `ext/misc/regexp.c`. It defines the flag as 0 because 3.28 lacks it; 3.51 defines it, so the shim does nothing and its comment is wrong. We leave it alone until then so that rebasing onto main's `regexp.c` changes doesn't conflict.

- **TODO**: After the upgrade, stop passing Lua temp tables to threads by
  acting out a `CREATE TEMP TABLE`.

  When a stored procedure passes a `db:table()` to `db:create_thread()`, the
  thread's SQLite connection has to learn about the table. Today
  `clone_temp_tables()` in `lua/sp.c` runs `CREATE TEMP TABLE` on the thread's
  connection while the thread-global `tmptbl_clone` in `db/sqlglue.c` is set,
  and any temp table created during that statement points at the parent's
  storage. The parent does the same thing with `set_tmptbl()` to attach the
  shared lock. This depends on `CREATE TABLE` creating exactly one temp table.
  3.51 broke that: the `UPDATE sqlite_temp_master` inside `CREATE TABLE` now
  keeps its row IDs in a throwaway temp table instead of a RowSet. For the
  upgrade we made both globals apply only to the next table created in the
  connection's temp database.

  The cleaner design is to add the parent's storage to the thread's temp
  database explicitly, under a new root page, and then register the table the
  way SQLite does when it opens an existing database: write the
  `sqlite_temp_master` row and parse its `CREATE` text with `db->init.busy`
  set, which allocates nothing. Then neither global is needed. Watch schema
  reloads (the row must be there so the table comes back) and the `DROP TABLE`
  at the end of the stored procedure (the thread must not free the parent's
  storage).

- **TODO**: Decide when to bring bb-plugins' sqlitex up to date with the 3.51
  btree interface.

  sqlitex is a copy of SQLite 3.8.9 in the bb-plugins repository. It calls
  the btree functions in `db/sqlglue.c` through its own prototypes in
  `sqlitex/sqlite_btree.h`, and the linker only matches names, so a changed
  argument list still links. 3.51 changed three of them:
  `sqlite3BtreeCount()` now takes a leading `sqlite3*`,
  `sqlite3BtreeClearTable()` writes an `i64` where sqlitex passes an `int*`,
  and `sqlite3BtreeIntegrityCheck()` has a different signature. sqlitex's
  `Next`, `Previous` and `Insert` prototypes already differ from comdb2's on
  main.

  None of this runs today. sqlitex only prepares statements, and the only
  bytecode it executes is the `sqlite_master` scan when it loads the schema.
  The calls are in its `OP_Count`, `OP_Clear` and `OP_IntegrityCk`. If
  sqlitex ever executes more than that, the mismatches corrupt memory. Fixing
  them could mean disabling those three opcodes when sqlitex is built against
  3.51 or later, or isolating sqlitex behind one adapter (the design parked on
  the `sqlitex-isolate` branch of the `schakravorti/bb-plugins` fork).

- **TODO**: Make test clients that check results only with `assert()` fail in
  release builds too, on `main`.

  `main`'s CI builds RelWithDebInfo with `-DNDEBUG`, which compiles `assert()`
  out. A test client whose checks are all asserts then always exits 0 and
  passes whatever happens, unless it crashes or hangs. `sqlite-wip` builds
  Debug, which turned those checks back on and showed that
  `tests/tools/cdb2api_stale_localcache.cpp` had been passing on `main`
  without checking anything. On `main` it bypasses the local cache it is
  meant to test, so a Debug build fails its first check. Many other
  `tests/tools` clients use the same assert-only style and haven't been
  surveyed. Adding `#undef NDEBUG` to the test tools was turned down. The fix
  is to replace the asserts with checks that print the failure and exit
  non-zero in every build type.

- **TODO**: Run queries with `NULLS FIRST` / `NULLS LAST` in their `ORDER BY`
  in parallel.

  3.51 accepts `NULLS FIRST` and `NULLS LAST`, but parallel SQL doesn't
  support them yet. `describeExprList()` in `db/dohast.c` returns NULL for
  an `ORDER BY` term with a non-default NULL order, so such a query runs
  serially. Supporting it needs both halves: the SQL text that `dohast.c`
  generates for each branch must carry the NULL order, and the merge in
  `db/dohsql.c` (`_cmp()`) must sort NULLs the same way.

## Post-merge checklist

Loose ends found while merging `sqlite/src`. The tree builds now, so each
of them can be checked.

- [x] Replace `SQLITE_STOREP2` in `db/sqlexplain.c`. 3.51 removed it, so the
  EXPLAIN output code that tests for it no longer compiles.

- [x] Update the prototypes in `db/sqlglue.c` to match the 3.51 btree headers.
  `sqlite3BtreeCreateTable()` now takes a `Pgno*` instead of an `int*`, and
  `sqlite3BtreeClearTable()`, `sqlite3BtreeCursor()`,
  `sqlite3BtreeIntegrityCheck()` and `sqlite3BtreeCount()` changed too.

- [x] Audit `sqlite3BtreeCursorIsValidNN()` in `db/sqlglue.c`. Ours always
  returns 1 (its comment says "TODO: This is not right"), but code in 3.51's
  `vdbe.c` that merged without a conflict now calls it and trusts the answer.
  (Audited 2026-10-01: every acting call site already existed in main with the
  same stub, or is compiled out; behaviour is unchanged from 3.28.)

- [x] Bring the `ext/misc` files that the sqlite library compiles up to
  3.51.2, keeping their comdb2 changes. `series.c` (`c33e7117c`) and
  `completion.c` (`9f8e6d656`) are 3.51.2 plus comdb2 changes. carray moved
  to the core as 3.51.2's `src/carray.c` with `SQLITE_ENABLE_CARRAY`
  (`e0307fac3`); `ext/misc/carray.c` and `carray.h` are gone, and blob
  arrays use comdb2's `struct cdb2vec`, declared in `sqlite.h.in`.
  `regexp.c` is newer than 3.51.2 (see below).

- [ ] Check that every vendored file is pristine upstream 3.51.2 plus comdb2
  changes. A byte comparison only catches untouched copies; files with comdb2
  changes need their comdb2 halves stripped and the rest compared with
  3.51.2. That check found dead 3.28 leftovers in
  `sqliteInt.h` (`Table.pNextZombie`, the `sqlite3WindowRemoveExpr*`
  declarations) and `btree.h`.
  Exception: `ext/misc/regexp.c` came from a SQLite version newer than 3.51.2
  in `5a1af56b5`, so it will not match 3.51.2. Do not reset it to 3.51.2:
  that would drop features such as `X{p,}` and the `\-` escape, which
  `yast.test/regexp1.test` and `regexp2.test` check.

- [x] Rename `sqlite/src/sqlite_btree.h` back to `btree.h`. Only
  `db/sqlglue.c` and `sqliteInt.h` include it. `berkdb/dbinc/btree.h` doesn't
  clash: berkdb includes it as `dbinc/btree.h`, and no target that includes
  `<btree.h>` has `berkdb/dbinc` on its include path. bb-plugins' explain
  plugin includes `btree.h`, so it didn't compile until the rename.

- [ ] Make RelWithDebInfo the default build type again in the top-level
  `CMakeLists.txt`, as on main. This branch defaults to Debug so that CI,
  which passes no build type, keeps running SQLite's asserts during the
  upgrade. RelWithDebInfo still builds when asked for.

## Observations and Decisions

### General

- We have cherry-picked specific extensions from SQLite rather than support all
  of them, presumably to reduce maintenance surface area.
- `PRAGMA integrity_check` reports "wrong # of entries in index" for every
  index, because the `sqlite3BtreeIntegrityCheck()` stub in `db/sqlglue.c`
  never writes the `aCnt[]` counts that 3.51 now compares (upstream
  `d90ecb5d6e`). We are leaving it, because comdb2 users don't run this
  pragma.

### `db/dohast.c`

- **DECISION**: When `sqlite_struct_to_string()` writes a FROM item back out
  as SQL, name views and tables from view bodies by the database they were
  resolved in, not by the database name that the user typed. Give up on CTE
  references.

  3.51 moved `zDatabase` into a union (`u4`). When a view is expanded, the
  slot gets the view's subquery and the database name that the user typed is
  freed. Items from a view body get a `Schema *` there instead. So reading
  `zDatabase` the 3.28 way would print a pointer as a string.

  - A view is written as `"<db>"."<view>"`, using the database it was found
    in and the view's own name (`pSTab->zName`). So `LOCAL_db2.v` becomes
    `"db2"."v"`, which is the same database since class prefixes are
    ignored. It is also the name the column references already use.
  - A table from a flattened view body is written with the view's database.
    This fixes a bug. In `SELECT ... FROM t1 JOIN db2.v`, where `v` is
    `SELECT * FROM t2`, 3.28 wrote the body's table as `"t2"`, which names
    a local table. It is now `"db2"."t2"`.
  - A CTE reference returns NULL, so the query runs the normal way. Its
    temporary table has no schema, so there is no database to name. A query
    that references a CTE is never pushed down or run in parallel anyway.

### `sqlite/CMakeLists.txt`

- Certain files are generated at build time (see `tool` directory and comments
  in `CMakeLists.txt`).
- Reorganized `CMakeLists.txt` to clarify which files are stock SQLite vs.
  Comdb2-related.

### `sqlite/ext/misc/series.c`

- comdb2 builds SQLite with `-DZERO_ARGUMENT_GENERATE_SERIES`, so
  `generate_series` with no start argument still counts from 0, as it did in
  3.28. Since 3.37, SQLite rejects that form unless this define is set.
  SQLite made the change only so that `series.c` could demonstrate an
  xBestIndex that requires an argument (check-in 459d85a2898d6a53). Users
  rely on the old form, so comdb2 keeps it.

### `sqlite/src/alter.c`

- Disable SQLite's logic because we handle much of DDL ourselves.

### `sqlite/src/analyze.c`

- **DECISION**: The stat4 sample tunables must not turn sampling back on when
  the connection has turned it off.

  If the `SQLITE_Stat4` optimization is disabled on the connection,
  `stat_init()` sets `mxSample` to 0, which means "collect stat1 only".
  `stat4_samples_multiplier` overwrites `mxSample` and `stat4_extra_samples`
  adds to it, so either tunable could make `mxSample` non-zero again and
  re-enable sampling. We now apply both only when `mxSample` is already
  non-zero. The tunables change the number of samples, but they don't decide
  whether sampling happens.

- **DECISION**: Use upstream's rounding rule for stat1 figures in our copy of
  the `sqlite_stat1` loop.

  Each number in a stat1 row is the average number of rows per distinct key
  prefix. We used to round any value between 1.0 and 2.0 up to 2.0. That made
  a nearly unique column look like it had 2 rows per value, and the planner
  would treat it as twice as expensive as a unique index, which could make it
  choose a different index. For example, a column with 999 distinct values in
  1000 rows is effectively unique, but we reported it as 2. Upstream rounds
  down to 1 when the real value is under 1.1, and we now do the same.

  Our copy of the loop only exists so we can use our own row count and loop
  over `nCol-1` instead of `nKeyCol`. It was never meant to change the
  estimate, so it should round the same way upstream does.

- **OBSERVATION**: `StatAccum.nActualRow` and upstream's `nEst` hold different
  values; one is not a duplicate of the other. For a sampled index, `nEst` is
  the number of rows sampled and `nActualRow` is the number of rows in the
  whole index. See the entry below on `stat_init()`'s fifth argument.

- **OBSERVATION**: Upstream passes both N (the number of index columns) and K
  (the number of key columns) because the gap between them depends on the kind
  of index. comdb2 only has one kind of index, so the gap is always 1.

  K is always `pIdx->nKeyCol`. N depends on the index:

  | index shape | N | relation |
  |---|---|---|
  | index on a rowid table | `nColumn` — the key plus the rowid | N = K+1 |
  | secondary index on a WITHOUT ROWID table | `nColumn` — the key plus the P primary key columns | N = K+P |
  | the primary key index of a WITHOUT ROWID table | `nKeyCol` | N = K |

  In the third case the index is the table itself, so its `nColumn` counts
  every column in the table. `analyzeOneTable()` uses `nKeyCol` as N instead,
  so that `sqlite_stat1` describes only the primary key columns. `statGet()`
  uses K to decide how many numbers go in a `sqlite_stat1` row, and `N-1`
  would give the wrong count in the second and third cases.

  comdb2 can only create the first kind. `parse.y` wraps the whole
  `table_option_set` rule in `%ifndef SQLITE_BUILDING_FOR_COMDB2`, so
  `WITHOUT ROWID` doesn't parse and `convertToWithoutRowidTable()` is never
  called. Every index we analyze ends with the genid, so N = K+1 always.

- **DECISION**: Pass K to `stat_init()` explicitly instead of computing it as
  N-1.

  As in upstream, `statInit()` reads K from `argv[1]` and stores it in
  `StatAccum.nKeyCol`, and the `sqlite_stat1` loop in `statGet()` runs up to
  `p->nKeyCol` instead of `p->nCol-1`.

  The K we pass is our own count of key columns, not `pIdx->nKeyCol`.
  `pIdx->nKeyCol` includes DATACOPY columns, which are stored at the end of
  the key as extra data and can't be searched on. The local variable `nCol` in
  `analyzeOneTable()` already stops counting at the first DATACOPY column, so
  we pass `nCol` as K and `nCol+1` as N.

  Computing K as N-1 would also give the right answer, since N = K+1 always
  holds in comdb2 (see above). We pass it anyway for two reasons. It keeps
  upstream's `assert(nKeyCol<=nCol)` and `assert(nKeyCol>0)` working, and
  those asserts are the only check that we cut off the DATACOPY columns
  correctly. It also keeps our stat1 loop identical to upstream's, so future
  upstream changes to it can be copied over directly.

- **DECISION**: Pass comdb2's real row count to `stat_init()` as a fifth
  argument, after upstream's four, so upstream's arguments keep their
  positions.

  Upstream passes four arguments: N (index columns), K (key columns), C (the
  `OP_Count` of the index), and L (`PRAGMA analysis_limit`). For a large
  table, comdb2's `ANALYZE` doesn't read the whole index.
  `bdb_summarize_table()` picks a random subset of its pages, and `OP_Count`
  only counts the rows on those pages. So we also pass A, the number of rows
  in the whole index from `analyze_get_nrecs()`, in register `regStat+5`. A is
  used as the total row count in the `sqlite_stat1` row, and stat4's counts
  are multiplied by A/C to scale them up to the whole table. If the index
  wasn't sampled, `analyze_get_nrecs()` returns -1 and C is used as-is.

  `OP_Count` always asks for an exact count (P3 = 0), because
  `sqlite3BtreeRowCountEst()` isn't implemented for our btree.

- **DECISION**: Merge the `analyze_empty_tables` tunable into upstream's
  partial-index check instead of keeping it as a separate patch.

  Stock SQLite writes no `sqlite_stat1` row for an empty index. The planner
  treats a missing row as "unknown" rather than "empty", and assumes the table
  is large. With `analyze_empty_tables` on, an empty index still gets a row.
  Our `statGet()` writes its row count as `MAX(nRow, 1)`, so the planner
  treats the table as tiny instead of huge.

  3.51 does the same thing for partial indexes, so we added our tunable to
  that check. This changes one behavior: an empty *partial* index now gets a
  `sqlite_stat1` row even when the tunable is off.

- **DECISION**: Keep our own second `OP_Rewind` to skip the stat4 sample loop
  for an empty index. Upstream's replacement doesn't work for us.

  An empty index now jumps to the code that writes the `sqlite_stat1` row (see
  the previous entry), so something else has to skip the stat4 sample loop.
  Upstream does this by checking the row count in the stat1 row: `OP_Cast
  regStat1` followed by `OP_IfNot regStat1`, which jumps when the count is 0.
  Our `statGet()` writes `MAX(nRow, 1)`, so the count is never 0 and the jump
  never happens. Instead we emit a second `OP_Rewind` (`addrRewind`) whenever
  an empty index can reach the stat1 write: with `analyze_empty_tables` on, or
  for a partial index. Without it, an empty partial index ran the sample loop
  with no rows and hit an assert in `sampleInsert()`. It is a separate address
  from upstream's `addrGotoEnd`.

  The rewind only works because `sampler_first()` in `bdb/summarize.c` resets
  the sampler. Before that reset, a rewound sampled cursor always looked empty
  and every index lost its stat4 samples.

  Upstream's `OP_IfNot` is still emitted and patched even though it never
  jumps for us. Patching it keeps its `p2` pointing at a sensible address
  instead of address 0.

- **DECISION**: Write the stat4 sample loop as one `#if/#else`, with a
  separate upstream version and comdb2 version, instead of four `#if` blocks
  mixed into upstream's code.

  Upstream reads each sampled row back from the table: it gets the rowid,
  seeks to it, loads every index column, and builds a record. We don't have a
  rowid. Our sample is the packed index row that the accumulator already
  holds, so we fetch it with `STAT_GET_ROW` and never use the table cursor.
  The loop also ends differently. Upstream stops when the rowid is NULL. We
  stop when `regEq` is NULL, because `statGet()` returns NULL for
  `STAT_GET_NEQ` once there are no more samples.

  The two versions only share three `callStatGet()` calls. Repeating those
  three calls in our version keeps the upstream version as one unbroken
  twelve-line copy, so future upstream changes to it should merge without
  conflicts.

- **OBSERVATION**: `PRAGMA analysis_limit` now works fully in comdb2. The limit
  was already passed to `stat_init()`, and `statPush()` already returned a
  signal to skip ahead, but nothing used that signal. The 3.51 code that calls
  `statPush()` does. The default limit is 0, which emits a plain `OP_Next`, so
  the generated code only changes if the pragma is set.

### `sqlite/src/build.c`

- **DECISION**: Use upstream's one-argument `sqlite3DbMaskAllZero()` and
  `DbMaskAllZero()`/`DbMaskNonZero()` macros, and remove comdb2's extra
  `start` argument.

  comdb2 raises `SQLITE_MAX_ATTACHED` to 100 so a query can reach more than
  10 remote databases. That makes the database mask a byte array, and SQLite
  checks it with `sqlite3DbMaskAllZero()`. We had added a `start` argument,
  the byte to begin scanning from, for one caller: `sqlite3_stmt_has_remotes()`
  in `vdbeapi.c`. It checks databases 2-7 in byte 0 separately (`main` and
  `temp` are databases 0 and 1), then asks whether anything from byte 1
  onward is set. Every other caller passed `0`, which does the same as
  upstream's version. But the macros had to carry the argument too, so every
  macro call site needed a comdb2 `#if` pair, including new upstream ones such
  as `sqlite3VtabUsesAllSchemas()` in `where.c`.

  `sqlite3_stmt_has_remotes()` now checks the bytes from 1 onward with its
  own loop. The function and macros are back to stock, and the `#if` pairs
  are gone from `vdbeaux.c` and `wherecode.c`. The call in
  `sqlite3FinishCoding()` here is gone: 3.51 removed the `if`
  it sat in. Nothing changes in
  behaviour. Upstream's version scans `sizeof(yDbMask)` bytes, the same range
  ours scanned with `start = 0`.

- **DECISION**: Take upstream's two-argument `sqlite3RunParser()` in
  `sqlite3NestedParse_int()`, and drop the `pzErrMsg` parameter from it and
  its two wrappers.

  3.51 no longer passes the parser's error message out through a third
  argument. It leaves it in `pParse->zErrMsg`, which a nested parse doesn't
  reset. `sqlite3NestedParsePreserveFlags()` used the plumbing only to put the
  message back there, so it now gets that for free.

- **DECISION**: Rebuild comdb2's `sqlite3FindTable_int()` on 3.51's search
  instead of keeping our 3.28-style loop.

  3.51 split the search into a qualified branch and an unqualified branch,
  and moved the `sqlite_schema` aliases into both. Our old loop no longer
  compiles (`MASTER_NAME` is gone). Keeping it would also mean copying the
  alias code into our half. So we take upstream's search verbatim and add
  three guards:

  - A qualified name is matched on `dbName` rather than `zDatabase`.
  - A qualified name that matches no schema falls through to the remote-table
    code instead of returning 0.
  - An unqualified name skips the attached databases, which are remote
    tables, so it only resolves to temp or main.

  The comdb2 tail changes to fit. It only checks the remote class when the
  table was found in an attached database (`i>1`). The old rejection of
  unqualified names found in an attached database is gone, because nothing
  reaches it now.

  This also fixes a bug. Suppose `t` is an fdb alias, and remote tables
  `db1.t` and `db2.u` have been used, so `db1` and `db2` are attached in
  that order. `SELECT * FROM t` resolves through the alias. But if `db2.t`
  has also been used, the same query fails with "no such table". The old
  loop overwrote its answer for each attached schema, so only `db2`'s
  counted. It found `t` there, and the check that refuses a remote table
  named without a database (`i>1 && p && !zDatabase`) discarded it and
  skipped the alias lookup. It now always tries the alias.

- **DECISION**: In `createTableStmt()`, replace the dead `" DATETIMEUS "`
  entry at the end of comdb2's `azType[]` with one for `SQLITE_AFF_FLEXNUM`.

  `azType[]` is indexed by affinity. The `" DATETIMEUS "` entry sat at
  affinity 0x4F, which no affinity used before 3.51. 3.51's new
  `SQLITE_AFF_FLEXNUM` is 0x4F in our numbering (`'O'`), so without this
  change FLEXNUM columns would be written as `DATETIMEUS`.

### `sqlite/src/decimal.h` (decimal math)

- Looks like we use the `decNumber` library for decimal math
  - Written by someone at IBM
  - https://github.com/dnotq/decNumber
  - `src/decimal.h` typedefs `decQuad` to `sql_decimal_t`
- However SQLite now includes a decimal extension (`ext/misc/decimal.c`)
  - https://sqlite.org/floatingpoint.html#the_decimal_c_extension
  - Stores decimals as strings, supports arbitrary precision math
- It looks like the `decNumber` library is _way_ more comprehensive
  - Tries to be more space efficient
  - More focused on being performant
  - Wider variety of operations support
  - Fully implements the IEEE 754 decimal arithmetic spec
- https://tutti.prod.bloomberg.com/comdb2/programming/decimals
  - Looks like we specifically only support `decimal32`, `decimal64`, and
    `decimal128`, hence only typedef'ing `decQuad`.
  - The conceptual representation is `sign * significand * (10 ^ exponent)`,
    where each of decimal type can store a different number of digits for
    the significand and exponent.

### `sqlite/src/expr.c`

- **DECISION**: Drop our `EP_Generic` patch in `sqlite3ExprAffinity()` and use
  upstream's version.

  SQLite added `EP_Generic` in 2014 (`fbb24d1092`) for an optimization that
  rewrote `x IN (y)` as `x==y`. The flag told `sqlite3ExprAffinity()` to
  ignore the affinity of `y`. comdb2 found this broke affinity and commented
  out the check (it was already commented out, marked "breaks affinity", in
  the 2017 initial import). In 2019 SQLite reached the same conclusion: it
  removed the optimization because it "causes difficult affinity problems"
  (`790b37a240`), and later removed the flag entirely. Upstream's code now
  does what our patch was for, so taking it loses nothing.

  The 3.26 upgrade (`c335397f1`) accidentally undid our patch. It turned the
  commented-out line into an `#if defined(SQLITE_BUILDING_FOR_COMDB2)` block,
  which turned the check back on for comdb2 builds only. From 2018 until this
  upgrade, comdb2 behaved like stock SQLite here.

  The `sqlite3ExprSkipCollate()` call in our version isn't lost either.
  Upstream moved the same logic into `sqlite3ExprAffinity()` itself
  (`a7d6db6ac0`), and it now also checks `EP_Skip|EP_IfNullRow`.

- **DECISION**: In `sqlite3ExprCodeGetColumnOfTable()`, keep passing `-1` to
  `sqlite3ColumnDefault()` instead of `regOut`, so that no `OP_RealAffinity`
  is emitted after reading a REAL or float column.

  To save space, stock SQLite may store a REAL value that is a whole number
  (e.g. `3.0`) as an integer. After reading a REAL column, it emits
  `OP_RealAffinity` to turn such a value back into a real. comdb2 never stores
  reals as integers: `db/sqlglue.c` converts each on-disk `SERVER_BREAL` field
  straight into a `MEM_Real`. So the opcode never does anything for us, and we
  stopped emitting it in 2013 (DRQS 40468319).

  The patch has two halves, and both must stay. `expr.c` passes `-1`, and
  `sqlite3ColumnDefault()` in `update.c` only emits `OP_RealAffinity` when
  `iReg>=0`. Without the `update.c` check, SQLite would emit the opcode on
  register -1. A 2013 merge dropped that check and debug asserts caught it in
  2014 (DRQS 48268498). The other caller, `pragma.c`, passes a real register
  and still gets the opcode, which is harmless.

  We take upstream's placement of the call (inside the `else`, without the
  `if( iCol>=0 )`). This loses nothing. The case it no longer covers is an
  `INTEGER PRIMARY KEY` column, which is read with `OP_Rowid`, and `OP_Rowid`
  ignores the default value the call would attach.

- **DECISION**: In the `EP_FixedCol` branch of `sqlite3ExprCodeTarget()`, use
  upstream's version and extend `zAff[]` to include every comdb2 affinity.

  This branch keeps constant propagation correct when column types differ:

  ```sql
  CREATE TABLE t1(a INT, b TEXT);
  INSERT INTO t1 VALUES(123,'0123');
  SELECT * FROM t1 WHERE a=123 AND b=a;     -- 1 row
  SELECT * FROM t1 WHERE a=123 AND b=123;   -- 0 rows
  ```

  `b=a` compares the values as numbers, but `b=123` compares them as text, so
  the optimizer can't just replace `a` with 123. Instead it keeps the
  reference to column `a`, marks it `EP_FixedCol`, and codes the constant
  using `a`'s affinity. `zAff[]` is the table that maps each affinity to the
  `P4` string that applies it.

  Our only change to this code has always been adding a row to `zAff[]` for
  each comdb2 data type. So we took upstream's version and checked that all of
  our rows are there, including `SQLITE_AFF_FLEXNUM`, which arrived with the
  new `sqliteInt.h` after the table was last extended.

### `sqlite/src/func.c`

- **DECISION**: In `substrFunc()`, use upstream's code and define
  `SQLITE_SUBSTR_COMPATIBILITY=1` in `definitions.cmake`, instead of keeping
  comdb2's `if (p1 == 0) p1 = 1;` line.

  comdb2 makes `substr(X,0,N)` return the first N characters of X, the same as
  `substr(X,1,N)`. Upstream's `SQLITE_SUBSTR_COMPATIBILITY` option does exactly
  this.

  Keeping comdb2's line would have changed the result for a NULL start
  position. Upstream now checks for a NULL start only when the start position
  is 0, so comdb2's line would change the 0 to 1 before that check ran, and
  `substr('abc', NULL)` would return `'abc'` instead of NULL. Upstream's option
  does the change after the check, so a NULL start still returns NULL.

  Because of the define, `SUBSTR_COMPATIBILITY` now appears in
  `PRAGMA compile_options`.

- **OBSERVATION**: In `sumStep()`, comdb2's branch for `decimal` values has to
  come before upstream's code, not after it.

  Upstream now wraps its integer and real handling in `if( p->approx==0 )`.
  Git merged comdb2's `else if( type==SQLITE_DECIMAL )` branch without a
  conflict, but attached it to that new `if`, so it only ran after `approx`
  was set. The first decimal value then went into the double sum instead of
  `decSum`. `sumFinalize()` checks `approx` before `decs`, so `sum()` of the
  decimals 1.1, 2.2 and 3.3 returned 1.1 as a double.

  The decimal branch now runs first, so a decimal value only ever changes
  `decSum`, as it did in 3.28.

### `sqlite/src/fwd_types.h`

- I guess we need to be able to refer to some SQLite structures in `db/` code.

### `sqlite/src/global.c`

- Disable SQLite page cache because we use BerkeleyDB.

### `sqlite/src/json.c`

- **DECISION**: Port comdb2's two JSON value patches from the old
  `ext/misc/json1.c` into `json.c`, and leave out its number parser.

  Datetime, interval and decimal values are written into JSON as their text
  form, as json1.c did. 3.28 had one place that turned an SQL value into
  JSON; 3.51 has two (`jsonAppendSqlValue` for json_object, json_array,
  json_quote and json_group_*, and `jsonFunctionArgToBlob` for json_set,
  json_insert and json_replace), so both carry the same case labels. Without
  them the first group fails with "JSON cannot hold BLOB values" and the
  second silently stores null.

  json1.c parsed numbers with `strtod`, so a plain `json_valid()` accepted
  inf, infinity, nan and AIX's NaNQ. 3.51 parses inf and nan itself but marks
  them as JSON5. In the comdb2 build they count as standard JSON again, and
  NaNQ is added to `aNanInfName[]`, because cson writes non-finite doubles
  as unquoted inf and nan.

  3.51 converts these tokens when it parses JSON into JSONB, so they do not
  survive a round trip through a JSON function the way they did on 3.28.
  inf and -inf come back as `9e999` and `-9e999`, which still read as
  infinity. nan becomes JSON `null`, so `json()` and `json_set()` write
  `null` where 3.28 echoed `nan`, and `json_type()` says `null` instead of
  `real`. Extracting nan as an SQL value gives NULL on both versions, since
  SQL has no NaN. JSON text stored in a column is never changed. Keeping
  the nan token would need a new JSONB encoding plus render and extract
  changes, and RFC 8259 has no NaN, so this is left as is.

  The `json_each` module also gets json1.c's
  `access_flag = (CDB2_ALLOW_ALL|CDB2_HIDDEN)`, so json_each, json_tree,
  jsonb_each and jsonb_tree stay out of comdb2_systables like the other
  table-valued functions. 3.51 registers these modules on first use, so
  without the flag the listing depends on what the connection has run.

  cson keeps its private copy of json1.c until it is rewritten.

### `sqlite/src/loadext.c`

- Some extension APIs are disabled because they're not consistent between
  SQLite and comdb2 semantics.

### `sqlite/src/main.c`

- Bloom filters are turned off for every connection. SQLite 3.38 added them:
  for some joins, the planner first reads the whole inner table to build a
  filter that lets it skip lookups. In comdb2 that read happens on the query's
  own cursor, so the whole inner table counts as read. A write by another
  client to a row the query never used then fails the commit: SELECTV with a
  verify error (rc -103), and SERIAL transactions that write with "transaction
  is not serializable" (rc 230). We reproduced both with a two-table join; the
  only difference between the passing and failing runs was whether the tables
  had been analyzed. We decided against keeping bloom filters for other
  isolation levels only, because the statement cache is not keyed by isolation
  level, and against a tunable, because our users rarely know to change
  tunables.

### `sqlite/src/malloc.c`

- Implement thread-safe versions of `sqlite3DbMalloc` and `sqlite3DbRealloc`.
  These thread-safe variants only seem to be used for fdb, maybe because SQLite
  resources are shared for concurrent queries that reference the same foreign
  db?

### `sqlite/src/md5.{h,c}`

- Adapted from SQLite's implementation in `src/test_md5.c`. Seems that SQLite
  does not expose this by default, maybe only when built with test flags.

### `sqlite/src/mem1.c`

- Use `blobmem` (specialized blob memory allocator?) when allocating large
  amounts of memory. Maybe more optimized or has fewer problems with
  fragmentation, etc.

### `sqlite/src/parse.y`

- The tokenizer (`tokenize.c`) converts a flat string of characters into a
  sequence of tokens, including: keywords (`SELECT`, `INSERT`), identifiers,
  `TK_SEMI`, `TK_SPACE`, etc. Other systems may refer to the tokenizer as a
  "lexer". The tokens are fed one at a time into the parser. `parse.y` specifies
  the grammar, i.e. what actions to take when a particular sequence of tokens is
  encountered. The parser maintains a stack of tokens. When the tokenizer feeds
  a new token into the parser, the parser **shifts** or pushes it onto a stack.
  If the top of the stack satisfies a grammar rule, the parser **reduces** or
  collapses those stack entries into the left-hand side of the grammar rule.

- How does the tokenizer classify ambiguous tokens? It "cheats" a little by
  keeping track of `lastTokenParsed` or calling `getToken(...)` to peek at the
  next token - this can be seen in functions like `analyzeOverKeyword`. The
  parser does NOT feed information back into the tokenizer.

- How does the parser handle ambiguous tokens? For example, it needs to be able
  to tell that in `SELECT begin FROM t`, `begin` is an identifier, not the
  `BEGIN` keyword. This is handled through `%fallback` lists in the grammar.
  When the parser sees a token from this list and the token cannot be used as a
  keyword in the current position of the statement being consumed, it attempts
  to parse as if the token is an identifier instead. The parser attempts to be
  **lenient** in this regard.

- **DECISION**: Keep the `if( pParse->pReprepare==0 )` guards for `explain`
  rules. These were introduced alongside the addition of
  `sqlite_stmt_explain(S, E)`, which allows the caller to change the explain
  mode or treat an `EXPLAIN ...` statement as a normal query.
  `sqlite_stmt_explain` internally reprepares the statement, so the guards are
  necessary to prevent the user-supplied state from being clobbered when
  re-parsing the query.

- **DECISION**: Keep the `SEMI` token in `explain` rules. On EOL, the tokenizer
  synthesizes `TK_SEMI`, so this does not break existing `EXPLAIN` statements
  that do not end in a semicolon. This just makes the `explain` rule consistent
  with other rules.

- **DECISION**: Disable `STRICT` mode for `CREATE TABLE`.

- **DECISION**: Accept `NULLS FIRST / LAST` syntax in a manner that is
  consistent with SQLite - allow it for `ORDER BY` whenever it appears in a
  query, disallow it for DDL with a call to `sqlite3HasExplicitNulls()`.
  `comdb2AddIndexInt()` is called from all paths that create indexes:
  `comdb2AddIndex()`, `comdb2AddPrimaryKey()`, and `comdb2CreateIndex()`.

- **DECISION**: Light the `isCreate` flag when writing to
  `u1.cr.constraintName`. It is a debug-only flag used to enforce the invariant
  that `u1.cr` members should only be accessed for `CREATE TABLE ...` and
  `ALTER TABLE ADD COLUMN ... CONSTRAINT x ...`. `u1.d` members are only active
  when a `RETURNING` clause is present in a query (i.e. never during DDL).
  SQLite always sets `isCreate` by calling `disableLookaside()` _before_ writing
  to `constraintName`. Do the same by calling `disableLookaside()` when reducing
  `ALTER TABLE`. `ASSERT_IS_CREATE` before writing to `constraintName`.

- **DECISION**: Migrate the comdb2 `DEFAULT` constraint rules from the 3.28-era
  `scanpt` grammar shape to upstream's `scantok` shape, even in the live
  `%ifdef SQLITE_BUILDING_FOR_COMDB2` branch. `comdb2AddDefaultValue` now receives
  the token-span pointers (e.g. `A.z, &A.z[A.n]`) instead of raw `scanpt` scan
  pointers. This is functionally equivalent for the single-token `term`
  productions, and keeping the same grammar shape as upstream reduces friction on
  future SQLite upgrades.

- **DECISION**: Keep `UPDATE ... FROM ...` disabled for comdb2. Upstream's shared
  UPDATE reduce action references the `from(F)` clause, but the comdb2 UPDATE
  production has no `from(F)` symbol. Wrap the FROM-handling block in
  `%ifndef SQLITE_BUILDING_FOR_COMDB2` (in *both* the `SQLITE_ENABLE_UPDATE_DELETE_LIMIT`
  and the `%else` branches) so it is excluded from the comdb2 build — otherwise
  lemon emits a reference to an undefined `F` and `parse.c` fails to compile.
  Leaving `UPDATE ... FROM` disabled until we work out what the execution layer
  needs to support it.

- **DECISION**: Bring the `%ifndef SQLITE_BUILDING_FOR_COMDB2` parity branches of
  `CREATE INDEX` and `DROP INDEX` back in line with pure upstream. They had
  accidentally picked up the comdb2 `dryrun` prefix; removed it so the parity
  (upstream-tracking) branch is verbatim 3.51.2.

- **OBSERVATION**: The `dryrun` prefix (a comdb2 nullable nonterminal) is inserted
  in-place into several *upstream* statement rules rather than added as separate
  `%ifdef`-guarded comdb2 rules: `DROP TABLE` (refactored to
  `drop_table ::= dryrun DROP TABLE ...`), `CREATE VIEW`, `DROP VIEW`,
  `CREATE TRIGGER`, `DROP TRIGGER`, and `create_vtab`. This is a known deviation
  from the "only add `%ifdef`-guarded lines to upstream" convention — these edits
  modify the upstream rule lines directly. Left as-is for now: converting each to
  a guarded fork would be a large, churny change for little benefit (`dryrun` is
  nullable, so the upstream syntax still parses).

- **DECISION**: Disable `RETURNING`, don't allow it to parse at all.

- **DECISION**: Allow CTE `AS [NOT] MATERIALIZED` to flow in - it's
  just an optimizer hint and this optimization may be performed
  as of today regardless.

- **DECISION**: Add `RETURNING` to comdb2's `%fallback ID` list, so that
  `returning` is a keyword but can still be used as a name:

  ```sql
  CREATE TABLE t(returning INT);
  SELECT returning FROM t;
  ```

  Also, although unreachable, sqlite code that we compile still requires the
  `TK_RETURNING` token to be defined in order to compile.

- **DECISION**: Keep SQLite 3.35's untargeted `ON CONFLICT DO UPDATE` (the
  last `ON CONFLICT` clause may omit the conflict target). Before the upgrade
  this was a syntax error in comdb2. When the new row clashes with several
  unique keys, only one existing row is updated: the one that clashes on the
  unique key declared last, because SQLite checks unique indexes newest first.
  For example, with `t(i int primary key, j int, k int unique)` holding
  `(0,1,0)` and `(1,0,1)`, `INSERT INTO t VALUES(0,9,1) ON CONFLICT DO UPDATE
  SET j=99` updates the row with `i=1`. Stock SQLite does the same for tables
  without an `INTEGER PRIMARY KEY`; comdb2 has no rowid primary key, so this
  rule always applies.

### `sqlite/src/random.c`

- We've made the random number generator thread-local instead of global to
  reduce contention amongst SQL threads.

### `sqlite/src/rowset.c`

- We have modified SQLite's `RowSet` to use BerkeleyDB temp tables to better
  handle large update/delete/etc. queries. See Rivers's commit `c026b966e`.

### `sqlite/src/shell.c.in`

- We have a patch to initialize comdb2's SQLite tunables in our build of the
  SQLite shell.
- Dropped this file entirely.

  ```
  commit 760b68a100908af2ab3355eb5ff186415707f40e
  Author: Shoumyo Chakravorti <schakravorti@bloomberg.net>
  Date:   Mon Aug 10 16:34:47 2026 +0000

      `shell.c`/`shell.c.in`: drop unbuilt `sqlite3` CLI

      These files were introduced in our source tree in previous SQLite upgrades but
      we currently don't build them. In the latest SQLite upgrade, these files have
      humongous diffs (+6,870 -2,294). Getting this to build is a low priority.
      Remove the files to avoid leaving things in an inconsistent/confusing state.

      Signed-off-by: Shoumyo Chakravorti <schakravorti@bloomberg.net>
  ```

### `sqlite/src/btree.h`

- We have completely replaced the B-Tree routines with our own to interact with
  BerkeleyDB instead. The functions are defined in `db/sqlglue.c`.

- **DECISION**: In comdb2 builds, add an extra `bias` argument to
  `sqlite3BtreeIndexMoveto()` that holds the VDBE opcode doing the seek.

  In 3.28, one function, `sqlite3BtreeMovetoUnpacked()`, handled seeks on both
  tables and indexes. comdb2 reused its int argument `biasRight` to pass down
  the opcode that issued the seek. Upstream later split the function into a
  table version and an index version. The table version kept `biasRight`, but
  the index version has no such argument.

  comdb2's index seek code needs the opcode. It uses it to choose the search
  direction, decide how duplicate keys are handled, record key ranges for
  SELECTV, and, for `OP_IdxDelete`, send the index key to the master instead
  of seeking. So we added the argument back to `sqlite3BtreeIndexMoveto()`.

  This doesn't pass down anything new. It restores an argument we already
  used for this purpose, which upstream removed.

- **DECISION**: Close a temp table when the last cursor on it is closed.

  Previously, `sqlite3VdbeFreeCursor()` was responsible for closing the
  `Btree`. Now, SQLite ties the lifetime of an ephemeral/temp `Btree` to its
  cursors, so `sqlite3BtreeCloseCursor()` automatically closes the table when
  the last cursor on it closes. We need to implement two things for this to
  work:

  1. Respect the `BTREE_SINGLE` flag when closing a cursor. This is what tells
     us that the table is a temp table.
  2. Implement `sqlite3BtreeClosesWithCursor()`. This is only called by SQLite
     in `OP_OpenEphemeral` to `assert` that the table will be closed
     automatically by closing the cursor.

### `sqlite/src/sqlite_tunables.{h,c}`

- We have defined some of our own tunables for SQLite.

### `sqlite3.h` / `sqlite/src/sqlite.h.in`

- Upstream doesn't keep `sqlite3.h` in its source tree. It generates it from
  `src/sqlite.h.in` using `tool/mksqlite3h.tcl`, and we now do the same. We
  patch `src/sqlite.h.in`. The generated `sqlite3.h` is written to
  `${PROJECT_BINARY_DIR}/sqlite/include` and is **not** checked in. We used to check
  in the generated header and patch it directly, which meant keeping the same
  patches in two files, and the two had drifted apart by thirteen changes.

- We don't patch `tool/mksqlite3h.tcl`; it's a copy of upstream's. Some other
  files are checked in only so that the script can run unmodified:

  - `manifest`, `manifest.uuid`, `manifest.tags` and `tool/mksourceid.c`,
    which it uses for the source ID, date and branch/tags.
  - `ext/rtree/sqlite3rtree.h`, `ext/session/sqlite3session.h` and
    `ext/fts5/fts5.h`, which it copies into the header even though we don't
    build those extensions.

  Because our sources are patched, `mksourceid` adds an `alt1` suffix to the
  source ID. That's fine, because nothing depends on the value.

- Code outside `sqlite/` that includes `sqlite3.h` needs two things: the build
  directory on its include path, and a build dependency on the generator so
  the header exists before it compiles. CMake doesn't track generated files
  across directories, so neither happens automatically. Linking the
  `sqlite3_header` INTERFACE library provides both.

  `sqlite3_header` doesn't link `sqlite`, because that would create a cycle:
  `sqlite` depends on `bdb`, and `bdb` includes `<sqlite3.h>`. Anything that
  already depends on `sqlite` gets the build ordering automatically. Targets
  that don't, such as `bdb`, `schemachange` and the five plugins, link
  `sqlite3_header` directly. (Every plugin includes `bbinc/comdb2_plugin.h`,
  so for plugins the link is in `cmake/plugin.cmake`.)

- `sqlite3.h` is alone in `${PROJECT_BINARY_DIR}/sqlite/include`, away from
  the private headers generated in `${PROJECT_BINARY_DIR}/sqlite`
  (`parse.h`, `opcodes.h`, `keywordhash.h`). bb-plugins' sqlitex is an older
  SQLite that generates its own copies of those. When `add_plugin` put
  `${PROJECT_BINARY_DIR}/sqlite` first on its include path, sqlitex compiled
  against comdb2's 3.51 copies instead.

- `tests/tools` and `tools/pmux` use the *system* SQLite, not ours.

#### Upgrade procedure for `sqlite3.h`

1. Save our changes as a diff against the old upstream file:

   ```sh
   diff -u sqlite/sqlite-<old>/src/sqlite.h.in sqlite/src/sqlite.h.in
   ```

2. Replace `sqlite/src/sqlite.h.in` with the new upstream copy and re-apply
   our changes. Copy the other files over unchanged:

   ```sh
   cd sqlite

   cp sqlite-<new>/VERSION \
      sqlite-<new>/manifest \
      sqlite-<new>/manifest.uuid \
      sqlite-<new>/manifest.tags \
      .

   cp sqlite-<new>/tool/mksourceid.c \
      sqlite-<new>/tool/mksqlite3h.tcl \
      tool/

   for h in ext/rtree/sqlite3rtree.h ext/session/sqlite3session.h ext/fts5/fts5.h;
     do cp sqlite-<new>/$h $h;
   done
   ```

3. Check that every re-applied change is inside a `SQLITE_BUILDING_FOR_COMDB2`
   guard. Drop any comdb2 backport of a feature that upstream now includes.

To verify, build the `generate_sqlite3_h` target and diff the generated header
against the previous release's. Then run `cc -fsyntax-only -Wall` on it, once
with and once without `-DSQLITE_BUILDING_FOR_COMDB2`.

### `sqlite/src/sqliteInt.h`

- We define additional affinity types for new datatypes like datetime,
  interval, etc.
- We had a cool Lingzhi patch to make `SQLITE_KEEPNULL` work in spite of our
  additional affinity types. Latest SQLite doesn't have `SQLITE_KEEPNULL` at
  all, removed the patch. **This means we have one less
  `#ifdef SQLITE_BUILDING_FOR_COMDB2` block now** (127 vs. 128).
- `SF_ASTIncluded`. We have added a `selFlag` related to parallel SQL execution
  that now conflicts with SQLite's own `SF_PushDown`. My only concern would be
  if changing the flag would break like fdb queries or something, but I don't
  think the AST itself is serialized, so maybe the actual flag value doesn't
  matter? In that case it should be safe to just pick a different flag value...
- **DECISION**: comdb2's DECIMAL and SMALL affinities are kept out of SQLite's
  "collapse to NUMERIC" shortcuts.

  comdb2 numbers DECIMAL and SMALL after NUMERIC, so SQLite's "is this a
  number type?" check says yes for them, which is what we want. 3.51 added
  checks that go further and treat every type from NUMERIC on as one of
  SQLite's own: `computeIndexAffStr()` collapses them to NUMERIC, and
  `sqlite3ExprNeedsNoAffinityChange()` skips the conversion. That is wrong for
  our types, because converting to DECIMAL or SMALL changes the value, so
  index lookups broke. `sqlite3IsComdb2NumericAffinity()` names the two
  types, and those two functions plus `whereAddIndexedExpr()` use it. We
  rejected reordering the letters so FLEXNUM comes before our types: the code
  still changes in the same places, and any type a future merge adds at the
  end would quietly be treated like ours.

### `sqlite/src/status.c`

- We do not use SQLite's page caching, so disable assertions that check whether
  page cache mutex is held, and never try to acquire page cache mutex.

### `sqlite/src/trigger.c`

- Our `sqlite_master` has an additional `csc2` column, needs to be set to NULL
  for triggers. Also, `MASTER_NAME` (`"sqlite_master"`) has been renamed to
  `LEGACY_SCHEMA_TABLE`.

### `sqlite/src/vdbe.c`

- **DECISION**: `OP_MakeRecord` calls `sqlite3VdbeSerialType()` and
  `sqlite3VdbeSerialPut()`, as it did before 3.51, instead of using upstream's
  inlined copy of their logic.

  Upstream's inlined code only knows SQLite's own types. A datetime, interval
  or decimal value would be written with the wrong serial type. Integers would
  also get upstream's variable width instead of our fixed 8 bytes. The merge
  took upstream's version without a conflict, because we hadn't edited those
  lines. Calling our functions keeps comdb2's encoding in one place, the one
  that code in `db/` already uses.

- **DECISION**: Compile the register-trace helpers
  (`sqlite3VdbeMemPrettyPrint()`, `memTracePrint()`, `registerTrace()`) only
  in debug builds, as upstream does.

  We had changed their `#ifdef SQLITE_DEBUG` to
  `#if defined(SQLITE_BUILDING_FOR_COMDB2) || defined(SQLITE_DEBUG)`, probably
  to debug an earlier SQLite upgrade. But everything that calls them is
  debug-only, so in release builds they were compiled and never run. The wider
  guard also broke the 3.51 merge: `registerTrace()` now reads
  `Mem.pScopyFrom`, which only exists in debug builds, so release builds
  stopped compiling. The `logmsg()` calls stay, because `LOGMSG_USER` output
  goes to the client that ran the SQL.

- **DECISION**: Don't use upstream's cache for large column values in
  `vdbeColumnFromOverflow()`. comdb2 always reads overflow content directly.

  SQLite keeps only part of a large row on its btree page, and the rest goes
  on overflow pages. 3.51 caches one large value from the overflow pages (over
  4000 bytes) so that reading the same column again doesn't go back to disk.
  comdb2 doesn't need this: a comdb2 cursor already holds the whole row in
  memory, so reading any column never goes back to disk. The cache also calls
  `sqlite3BtreeOffset()`, which comdb2 doesn't implement. We keep the rest of
  the function, which is the same read we used before.

- **DECISION**: Remove our block in `OP_Delete` that finished a deferred seek
  on the table cursor. Take upstream's `OP_Delete` as is.

  A DELETE that finds rows through an index can defer the seek on the table:
  the cursor holds the rowid but hasn't moved to the row yet. comdb2-old
  `3caa6b5a7` (DRQS 71326992, 2015, SQLite 3.8.9) hit this with a one-pass
  DELETE that searched two indexes on the same table. In upstream, the reads
  that build the index keys for `OP_IdxDelete` happened to finish the seek.
  comdb2 skips those index deletes in `sqlite3GenerateRowIndexDelete()`, so
  `OP_Delete` ran on a cursor that wasn't on the row. Our block finished the
  seek inside `OP_Delete`.

  Upstream later fixed the same bug for everyone (`bcf6884afd`, 2016, ticket
  16c9801ceba49). Since `68c0c71065` (2020), DELETE and UPDATE add
  `OP_FinishSeek` right after the WHERE loop whenever a seek was deferred. This
  doesn't depend on the index deletes we skip, so in 3.51 the table cursor is
  always on the row by the time `OP_Delete` runs, and our block never ran.
  Upstream's `assert( pC->deferredMoveto==0 )` would catch a case we missed in
  debug builds. Our block also called `sqlite3VdbeCursorMoveto()`, which 3.51
  removed.

  The rest of `3caa6b5a7` stays: `sqlite3BtreeDelete()` still skips a row
  that an earlier lookup already deleted, because two index lookups can return
  the same row.

- **DECISION**: `numericType()` returns 0 ("not numeric") for comdb2 datetime
  and interval values.

  Our block at the top of `OP_Add` and the other arithmetic opcodes handles
  the comdb2 type pairs it knows, such as interval plus interval. Any other
  pair, such as an interval plus a plain number (`ym + 1`), falls through to
  SQLite's generic arithmetic, which calls `numericType()` on each operand.
  3.28's version returned 0 for any value that was neither a number nor a
  string, so the generic code fell back to floating point, and our patched
  `sqlite3VdbeRealValue()` converted the interval. 3.51's version asserts that
  such a value is a string or blob, so the server aborted. Without asserts it
  would have parsed the interval's memory as a string.

  We patch `numericType()` rather than adding another branch to our block,
  because that is how we already teach SQLite's value helpers about our types
  (`sqlite3VdbeRealValue()`, `sqlite3VdbeIntValue()`, `sqlite3MemCompare()`),
  and the result is exactly 3.28's behaviour. The arithmetic opcodes are the
  only callers.

  3.51 also dropped the last step of the floating-point path, where 3.28
  turned a whole result back into an integer when neither operand was real.
  So `intds + 1` came back as `2.000000`. The comdb2 block after the
  arithmetic in `OP_Add` now puts that step back when one operand is a
  datetime or interval. Together with the `numericType()` change, this gives
  3.28's results.

### `sqlite/src/vdbeaux.c`

- **DECISION**: Move `sqlite3VdbeSerialType()` and `sqlite3VdbeSerialPut()`
  out of `vdbeaux.c` into `db/sqlglue.c`, and leave `vdbeaux.c` the same as
  upstream.

  Upstream inlined both functions into `OP_MakeRecord`. `SerialType` remains
  only inside an `#if 0` block kept for reference, and `SerialPut` was
  deleted. Nothing in the SQLite library calls either one anymore. comdb2
  still builds records outside the VDBE, in `db/sqlglue.c`, `db/fdb_bend.c`,
  `db/fdb_fend.c` and `db/sqlmaster.c`. Rather than keep patching code
  upstream no longer uses, we keep our own copies. `vdbeaux.c` uses upstream's
  text for both: the `#if 0` block is unchanged from 3.51, and we took
  upstream's side of the `SerialPut` conflict. The prototypes stay in
  `vdbeInt.h`, inside a comdb2 guard, so existing callers still see them.

  `sqlite3VdbeSerialTypeLen()`, `sqlite3VdbeSerialGet()` and
  `sqlite3SmallTypeSizes[]` stay in `vdbeaux.c` with our patches, because
  upstream still uses all three. A few comdb2 lines also stay, even though we
  otherwise took upstream's side of that conflict. The
  `#include <arpa/inet.h>` / `<flibc.h>` lines stay because `SerialGet()`
  needs their byte-order functions. The `END_INLINE_SERIALGET` marker stays
  because `tool/mkvdbeauxinlines.tcl` expects every start marker to have a
  matching end marker.

  The copies were moved as-is, including their `#if` guards, rather than
  rewritten as comdb2-only code, because there's no build to test against
  yet. See the TODO about simplifying them.

- **DECISION**: Store `MEM_IntReal` values as reals, not integers.

  This was decided while the function was still in `vdbeaux.c`, and the
  change moved with it to `db/sqlglue.c`.

  A `MEM_IntReal` value is a real held as an integer in `u.i`. Our version of
  the integer case in `sqlite3VdbeSerialType()` exists so that integers are
  always 8 bytes wide. That lets `sqlite3VdbeSerialPut()` write the whole
  `i64` at once instead of using SQLite's variable-width encoding. But that
  only decides how wide the value is, not whether it is stored as an integer
  or a real. Upstream decides between integer and real based on width: if the
  value takes 8 bytes either way, it keeps it as a real. For comdb2, every
  integer takes 8 bytes, so `MEM_IntReal` always gets serial type 7 (a real).
  The value has to be copied from `pMem->u.i` to `pMem->u.r` first, because
  `sqlite3VdbeSerialPut()` reads `u.r` for type 7.

- **DECISION**: Restore upstream's `__HP_cc` sign-extension workaround in
  `sqlite3VdbeSerialGet()`.

  `45366deb2` removed it as part of a general cleanup of AIX/HP-UX code, not
  to fix anything in comdb2. We only run on Linux and Solaris, so the code
  never runs either way. We put it back to stay as close to upstream as
  possible.

- **DECISION**: In `sqlite3MemCompare()`, use the `MEM_Small` comparison only
  when both values are numbers, and read `u.i` for `MEM_IntReal` as well as
  `MEM_Int`.

  `MEM_Small` means "compare at 4-byte float precision". It is what makes
  `floatcol = 0.1` match: the stored float converts to a slightly different
  double than the literal `0.1`, so a full-precision comparison would fail.

  `vdbe.c` sets the flag on *both* sides of a comparison with a SMALL-affinity
  column, before affinity has converted the values to their final types. So
  this code can be given a value that isn't a number at all. It used to read
  `u.r` anyway, and for a text or blob value that field holds leftover data,
  so `floatcol < 'abc'` returned an arbitrary answer. Now, if either side
  isn't a number, we skip this code and fall through to the code below, which
  already sorts numbers before text and blobs. Strings that look like numbers
  aren't affected, because `applyNumericAffinity()` has already converted them
  to `MEM_Real` or `MEM_Int`.

  A `MEM_IntReal` value is stored in `u.i`, so the code has to check for it
  alongside `MEM_Int`, or it reads the wrong field. No such value can reach
  this code until `vdbe.c` is merged, because all the code that sets that flag
  is in `vdbe.c`.

- **DECISION**: Leave `sqlite3IntFloatCompare()` out of the `MEMCOMPARE`
  inline region, so it isn't copied into the generated `memcompare.c`.

  Upstream made the function public in 3.51: `vdbeInt.h` declares it, because
  `vdbe.c` now calls it directly. `tool/mkvdbeauxinlines.tcl` makes every
  function in an inline region `static inline`, and a `static` definition
  after a public declaration doesn't compile. We end the region just before
  the function and start it again just after. That keeps `vdbeInt.h` and the
  function itself the same as stock SQLite; only our own marker lines change.
  The debug-only helpers `doubleLt()` and `doubleEq()` move out with it,
  because nothing else uses them.

  The cost is that our copies of `sqlite3MemCompare()` and the record
  comparison functions now call it as an ordinary function instead of
  inlining it. That only happens when an integer is compared with a real.

  The inline copies exist only because we compile SQLite one file at a time,
  and a compiler can't inline across files. Upstream normally builds the
  amalgamation, a single `sqlite3.c`, where it can. Once we build the
  amalgamation too (see the TODO), the compiler inlines these functions
  everywhere inside SQLite without our copies, which gets back most of what
  we lose here.

  The amalgamation won't inline anything into the callers in `db/`, because
  they are outside SQLite. Inlining is unlikely to matter much to them. It
  only saves one function call per comparison, because the comparison
  function's own helpers are inlined inside it either way, and every caller
  does much more expensive work around each comparison:

  - `sqlite3VdbeCompareRecordPacked()` / `temp_table_cmp()` in
    `db/sqlglue.c`: the comparison function for temp tables. It runs for
    every comparison while a temp table is built or searched, so it is the
    only real hot loop. But `bdb` calls it through a function pointer, which
    can't be inlined anyway, and in the packed-key case each call also
    allocates, unpacks and frees a record.
  - `sqlite3BtreeMovetoUnpacked()` in `db/sqlglue.c`, temp-table branch: one
    comparison per seek, after a `bdb_temp_table_find()` that costs far
    more.
  - `sqlite3BtreeMovetoUnpacked()` in `db/sqlglue.c`, truncated-key branch,
    and `bias_cmp()`, which `bdb/cursor.c` calls during the same kind of
    seek: these only run when a string in the search key is longer than the
    index column and find-by-truncate is on. The normal path uses `memcmp()`.
    `bias_cmp()` also converts the row from comdb2's on-disk format before
    every comparison.
  - `cursor_find_remote()` in `db/sqlglue.c`: seeks on remote tables. The
    network round trip dominates.
  - `_cmp()` in `db/dohsql.c`: merges the ordered results of a parallel
    `UNION ALL`, one comparison per row per `ORDER BY` column. It holds a
    queue lock while it compares.

### `sqlite/src/vdbeInt.h`

- Same bit used for `MEM_Comdb2` and `MEM_Term`. Safe because they are mutually
  exclusive. Former used to pass through data converted from client format into
  our row format, skipping SQLite format. Latter says whether string is
  null-terminated, but only relevant when data is in SQLite format (so would
  never be used/inspected if data is in our row format).

### `sqlite/src/vdbemem.c`

- **DECISION**: In `sqlite3VdbeMemCast()`, use upstream's code for casts to
  TEXT, and remove comdb2's version.

  After converting a value to text, upstream clears the flags for the value's
  old types, so that only `MEM_Str` is left. comdb2 replaced that line with an
  `if` statement that uses `&` where `&&` was meant.
  `(pMem->flags & MEM_Str)` is either 0 or 2, and `!pMem->db->mallocFailed` is
  either 0 or 1, so the condition is always 0 and the body never runs. The
  compiler removes it entirely. The body would have been wrong anyway, because
  `~(MEM_AffMask|MEM_Zero)` sets nearly every flag bit.

  So comdb2 has never cleared these flags. `applyAffinity()` already clears
  the integer and real flags, so the difference only shows in
  `CAST(<blob> AS TEXT)`: the result kept `MEM_Blob` and `MEM_Zero` alongside
  `MEM_Str`. With upstream's code the result is a plain text value, the same
  as in stock SQLite.

- **DECISION**: Remove the `sqlite_record()` SQL function, as upstream did.

  Upstream added `sqlite_record()` only to read the old `sqlite_stat3` table,
  and deleted it when `sqlite_stat3` support was removed. comdb2 still
  registered it, so it appears in `comdb2_completion()`, but nothing in comdb2
  calls it. A search of BBGitHub found no application code that uses it
  either.

  `tests/auth.test/t09` used to snapshot every `comdb2_completion()`
  candidate, including `sqlite_record()`. That snapshot was removed, because
  the test is about a non-op user's DISTINCT over a system table, not about
  the completion list.
