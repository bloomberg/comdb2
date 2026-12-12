# Check CHECK constraints on the replica

## Status

Proposed, 2026-12-11

## Summary

**Replica side.** While it builds a row, the replica runs every CHECK it can
evaluate exactly like the master.
- If every CHECK passes, it tells the master the row is already checked.
- If an INSERT fails a CHECK and a rerun can't change the result, the replica
  rejects the transaction at COMMIT with today's error, rc 403. Nothing goes to
  the master.
- Any other failure goes to the master with a "don't trust" message, and the
  master checks every row as it does today.

**Master side.**
- The master skips the CHECKs the replica already ran, on that table only.
- The master runs every other CHECK on the block processor thread that applies
  the transaction, with prepared statements kept per thread. Today that thread
  hands each CHECK to the SQL thread pool and waits for the answer.

Users see the same rows accepted or rejected, with the same error, at COMMIT.
One rare case changes. If a transaction also hits an error that only the master
sees, such as a duplicate key, the user gets the CHECK error instead. The
transaction fails either way.

## Context

For every row written to a table with CHECKs, the master runs one small internal
query per CHECK before it writes the row. The master already handles every
write in the cluster, so each added CHECK slows down every write.

Rows per second for inserts of 100 rows per statement on an 8-node cluster, with
every row passing its CHECKs. With 16 clients, all clients write to one table.
"Inline" is the master-side change alone.

| CHECKs | today | no CHECKs | inline |
|---|---:|---:|---:|
| **1 client** | | | |
| 2 | 17,200 | 30,000 | 27,000 |
| 8 | 7,900 | 30,000 | 22,600 |
| 32 | 1,200 | 30,000 | 14,200 |
| **16 clients** | | | |
| 2 | 16,700 | 32,800 | 26,600 |
| 8 | 8,000 | 32,800 | 23,100 |
| 32 | 1,600 | 32,800 | 13,100 |

Inline is 1.6 to 12 times faster than today, but the master still runs every
CHECK on every row, so it slows down as CHECKs are added.

The replicas already have the CHECK expressions loaded and skip them today.
Partial indexes already split the work this way. The replica decides whether a
row belongs in the index, and the master trusts that answer.

## Decision

```
                          REPLICA                 MASTER
1. row passes             send row,       ──►     write it,
   every check            "I checked"             skip the checks

2. INSERT that meets      reject at COMMIT        nothing sent
   the rules below,       rc 403
   fails a check

3. any other write        send row,       ──►     check every row,
   fails a check          "don't trust"           as today
```

### When the replica rejects on its own

The replica rejects alone only when the master would reject the same
transaction. That requires all of these:

- the transaction has only INSERTs, with no UPDATE or DELETE
- it doesn't run inside a stored procedure
- the values read no table and use only literals, client parameters and the
  functions listed in "Which checks the replica runs"
- no column that the INSERT leaves out has a function as its default
- the INSERT has no conflict clause other than `OR REPLACE`

| failing write | example | who decides | why |
|---|---|---|---|
| INSERT with literal values | `INSERT INTO t VALUES (5, 'abc', NULL)` | replica | the row is the same on every run |
| INSERT with client parameters | `INSERT INTO t VALUES (?, @name)` | replica | the client's values don't change on a rerun |
| INSERT with values computed from literals | `INSERT INTO t VALUES (2 + 3, upper('a'))` | replica | same result on every run, no table read |
| INSERT that reads a table | `INSERT INTO t VALUES ((SELECT max(id) FROM t) + 1)`, or `INSERT ... SELECT` | master | a rerun reads new data |
| INSERT that calls a function outside the list | `random()`, `now()`, `table_version('t')` | master | a rerun can produce new values. SQLite marks some of these as deterministic, so the replica goes by the list, not those marks. |
| INSERT that leaves out a column with a function default | `INSERT INTO t(id) VALUES (1)`, where another column defaults to `CURRENT_TIMESTAMP` | master | the default can change on a rerun |
| INSERT inside a stored procedure | `db:exec` in Lua with values from an earlier read | master | the procedure can catch a verify error and retry with new values |
| INSERT in a transaction that also updates or deletes | `UPDATE t2 ...` then a failing `INSERT INTO t ...` | master | the UPDATE can get a verify error, which apps retry. Today that error can come first. |
| UPDATE | `UPDATE t SET v = v - 10` | master | another transaction can change the row first |
| INSERT with a conflict clause | `ON CONFLICT DO UPDATE`, `DO NOTHING`, `INSERT OR IGNORE` | master | if another transaction inserts the same key first, the row becomes an update or is skipped |
| a CHECK on an auto-increment column | `CHECK (id > 0)` where `id` is auto-increment | master | the master fills in the value after the replica is done |

Why an UPDATE goes to the master:

```
CHECK (v > 0)
UPDATE t SET v = v - 10 WHERE id = 1

replica: reads v = 5, computes v = -5, the check fails
another transaction then sets v = 100
master:  sees that the row changed, reruns the UPDATE, computes v = 90, the check passes
```

A dropped CHECK is handled in two ways:

- If a CHECK was dropped while the transaction ran, the replica sees at COMMIT
  that the table's version changed. It sends the transaction to the master,
  which reruns it as today.
- If an `ALTER TABLE t DROP CONSTRAINT c` has committed on the master but a
  replica hasn't applied it yet, that replica can still reject a row with the
  removed CHECK until it applies the ALTER. The rejection is correct for a
  transaction that ran before the ALTER.

### Errors stay at COMMIT

Today the master reports a failing CHECK at COMMIT, not when the statement runs.
The replica does the same, because at the statement the failure often isn't
final:

| failing write | final when the statement runs? |
|---|---|
| INSERT at snapshot, read committed or serializable | no. Rows reach the master only at COMMIT, and a later write in the same transaction can fix or remove the row. The replica remembers each failing row and forgets it once it is fixed or removed. At COMMIT, it rejects only if a failing row is left. |
| UPDATE | no. The master can rerun it on newer data and accept it. |
| INSERT at the default level that meets the rules above | yes, but today the error comes at COMMIT, so the replica waits for COMMIT too |

With `SET TRANSACTION CHUNK n`, comdb2 commits every n rows, and each of those
commits counts as a COMMIT here. A failing row fails at the commit of its chunk.
Earlier chunks stay committed and later chunks don't start, as today.

### Which checks the replica runs

When a node loads the schema, it marks each CHECK "replica" or "master" based on
its expression. The mark is in memory only. It isn't in the schema or on disk,
and users don't see it. A CHECK is marked "master" if it uses any of these:

- a datetime, interval, decimal or 4-byte float column
- an auto-increment column
- `CAST`, `LIKE`, `GLOB`, `COLLATE` or the current time
- a function outside this list: `coalesce`, `ifnull`, `nullif`, `length`,
  `lower`, `upper`, `substr`, `trim`, `ltrim`, `rtrim`, `instr`, `typeof`,
  `min`, `max`, `round`

The listed functions give the same answer on both sides and can't raise an
error. `abs`, `hex` and `replace` can. On the replica, that error would stop the
statement instead of failing the transaction at COMMIT, so they are left off.

### Same answer on both sides

The replica rejects alone, so its answer must match the master's for both pass
and fail:

| difference | example | what the replica does |
|---|---|---|
| the master compares values without column types | the master rejects text `'3'` for `CHECK (c < 5)` | compares the same way |
| the stored value differs from the value the client sent | `5.5` in an int column is stored as `5` | gives up, and the master decides |
| the master has its own rule for "true" | a result of `2.5` fails, `NULL` passes | uses the same rule |
| double columns | for `CHECK (d/2 <= 2)` with d = 5, the master computes 2.5 and rejects | converts the value to real first |
| fixed-size byte columns with padding | `x'01'` in a `byte[4]` column is stored as 4 bytes | trusts only values that already have the declared size |
| several rows in one statement | an upsert row that was skipped | resets its result for every row |

### When the master checks anyway

- The tunable `check_constraints_on_replica` is on by default. Turning it off
  makes the master check everything again, starting with the next transaction.
- The master skips CHECKs only on the table the replica checked. It always
  checks foreign-key cascades, writes into the new table of a running schema
  change, schema-change rebuilds, tag-API writes, writes from another database
  and writes from older replicas.
- An old master doesn't know the "don't trust" message. While the replicas run
  a newer version than the master, a failing UPDATE at the default level gets
  "unknown osql opcode" instead of the CHECK error. Turn the tunable off until
  the master is upgraded. `osql_send_startgen` added its message the same way.
- During a rolling upgrade, two releases can mark the same CHECK differently.
  For example, a later release adds `json_valid` to the function list:

```
CHECK (json_valid(doc))

old replica:  json_valid is not on its list, so it marks the CHECK "master"
              and doesn't run it
new master:   json_valid is on its list, so it marks the CHECK "replica"
              and trusts the replica's answer

result:       nobody runs the CHECK, and a row with invalid JSON is stored
```

To prevent this, the replica sends one hash per table, computed from its marks
in CHECK order. Here the old replica sends the hash of "master" and the new
master computes the hash of "replica". The hashes differ, so the master checks
every row of that table, as today.

### Master-side statement cache

- Each block processor thread has its own SQLite handle. For every table it has
  written to, it keeps one prepared statement per CHECK, prepared the first time
  the CHECK runs. Only CHECKs run on this handle. Client queries, partial index
  queries and index expression queries still run on the SQL thread pool.
- No other thread uses these statements. A prepared statement can run on only
  one thread at a time, so sharing one copy would need a lock around every
  row's check. If table `t1` has 3 CHECKs, `t2` has 2, and 4 threads have
  written to both tables, the master keeps 4 × (3 + 2) = 20 statements.
- The normal statement cache keeps 10 statements per thread, set by
  `gbl_max_sqlcache`, and drops the least recently used one. If a table has 12
  CHECKs, every row runs all 12, so each statement is dropped before it runs
  again and is prepared again on every row. That is why the kept statements
  don't use it.
- After a schema change, the thread drops its statements and prepares them
  again on next use. A thread with no work for 5 seconds exits
  (`gbl_thd_linger`) and frees its statements.
- Each thread has one memory pool that SQLite takes its memory from. A schema
  change that runs on the thread destroys that pool, which would free the kept
  statements too. So the CHECK handle has a second pool of its own, used only
  while CHECKs run.
- The tunable `check_constraints_inline` is on by default. Turning it off hands
  each CHECK to the SQL thread pool again.

### Plan

1. The master's block processor thread runs each CHECK itself, with a prepared
   statement it keeps and reuses.
2. The replica runs the CHECKs. The master still checks everything, and a debug
   mode compares both answers on every row.
3. The master trusts the replica. This step adds the start flag, the "don't
   trust" message, the per-table hash, the tunable and counters.

## Consequences

Rows that pass should insert at about the no-CHECK rate, because the master no
longer runs their CHECKs.

## Open question

The master must store exactly the row the replica checked. We went through
these paths:

- auto-increment columns, whose CHECKs stay on the master
- column defaults, which the replica fills in
- conversion to the stored type, which sends the transaction to the master
- blobs that an UPDATE leaves unchanged, where the master reruns the transaction
  if another transaction changed them
- writes that skip the replica

Any other path that builds or changes a row on the master would break this
design.
