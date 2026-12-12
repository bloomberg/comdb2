# Check CHECK constraints on the replica

## Status

Proposed — 2026-12-11

## Context

When a row is inserted or updated in a table with CHECK constraints, the master
runs one small internal query per check, one after another, before it writes the
row. The cost grows with every check, and it all lands on the one node that
already handles every write in the cluster.

Single-row inserts on an 8-node cluster:

| checks | rows/s, 1 client | rows/s, 16 clients |
|-------:|-----------------:|-------------------:|
|   none |             ~30k |               ~30k |
|      2 |              17k |                17k |
|      8 |               8k |                 8k |
|     32 |             1.2k |               1.6k |

Running each check on the master's own thread, with its statement prepared once
per thread and reused, makes this 1.6x to 12x faster (13.9k rows/s at 32 checks),
but it is still work on the master for every row.

The replicas already have the CHECK expressions loaded; they skip them today.
Partial indexes already work the other way: the replica works out whether a row
belongs in the index, and the master trusts it.

## Decision

The replica runs the checks while it builds the row, and the master skips the
checks for rows that passed.

```
                       REPLICA                                MASTER
row passes        ── row + "I checked" ───────────────►  writes it, skips the checks
INSERT ... VALUES    rejects at COMMIT (rc 403)            receives nothing
  fails
anything else     ── "don't trust" + row ─────────────►  checks every row, as today
  fails
```

### Who may reject

The replica rejects on its own only when the master would certainly reject too:

| failing write | who decides |
|---|---|
| `INSERT ... VALUES` with literals or parameters | replica |
| `INSERT ... SELECT`, or VALUES with a subquery | master: a rerun reads new data |
| VALUES using `random()`, `now()`, ... | master: a rerun gives new values |
| `UPDATE`, upsert `DO UPDATE` | master: the row can change underneath |
| a check on an auto-increment column | master: the replica doesn't know the value |

An UPDATE depends on a row someone else can change:

```
CHECK (v > 0)
UPDATE t SET v = v - 10 WHERE id = 1

replica:  reads v = 5  →  v = -5  →  fails
meanwhile another transaction sets v = 100
master:   sees the row changed, reruns the UPDATE  →  v = 90  →  accepted
```

If a CHECK was dropped while the transaction ran, the replica sees the table's
version changed and hands the transaction to the master instead of rejecting,
so the master reruns it as today.

### Errors stay at COMMIT

Most failures aren't final when the statement runs: at snapshot and above a
later write in the same transaction can fix the row, and a failing UPDATE may be
rerun on newer data. A failing `INSERT ... VALUES` at the default level is final,
but it is still reported at COMMIT so the error code, the timing, and the
behavior across isolation levels stay as they are today.

### Which checks run where

Each check gets one label when the schema loads, "replica" or "master". Both
sides read the same label. A check stays on the master if it uses:

- a datetime, interval, decimal or 4-byte float column, or an auto-increment
  column;
- `CAST`, `LIKE`, `GLOB`, `COLLATE`, the current time;
- a function outside this list: `coalesce`, `ifnull`, `nullif`, `length`,
  `lower`, `upper`, `substr`, `trim`, `ltrim`, `rtrim`, `instr`, `typeof`, `min`,
  `max`, `round`. Each of these gives the same answer on both sides and cannot
  raise an error (`abs`, `hex` and `replace` can, and an error on the replica
  would stop the statement instead of failing at COMMIT).

### Same answer on both sides

The replica now rejects alone, so its answer must match the master's for both
pass and fail:

| difference | example | what the replica does |
|---|---|---|
| the master compares values without column types | `CHECK (c < 5)`, text `'3'`: master rejects | compares the same way |
| the stored value differs from what was typed | `5.5` into an int column is stored as `5` | gives up on the transaction, master decides |
| the master's own idea of "true" | result `2.5` fails, `NULL` passes | uses the same rule |
| double columns | `CHECK (d/2 <= 2)`, d = 5: master sees 2.5 | converts to real first |
| fixed-size byte columns with padding | `x'01'` in `byte[4]` is stored as 4 bytes | vouches only for full-size values |
| several rows in one statement | an upsert row that was skipped | resets its result for every row |

### Isolation levels

| level | rows reach the master | failing `INSERT ... VALUES` |
|---|---|---|
| default | as each statement runs | rejected at the first one, as today |
| snapshot, read committed, serializable | all at COMMIT | remembered; forgotten if a later write fixes or deletes the row; rejected at COMMIT if one is left |

### Rollout

- Tunable `check_constraints_on_replica`, on by default. Turning it off makes the
  master check everything again from the next transaction.
- Each table sends a short fingerprint of its labels, and the master trusts it
  only if it matches its own, so two versions that label checks differently
  never both skip one.
- Writes that don't go through a replica's SQL are always checked on the
  master: foreign-key cascades, schema-change rebuilds, tag-API writes, writes
  from another database, and older replicas.

### Plan

1. The master runs each check on its own thread with a kept prepared statement.
2. The replica runs the checks; the master still checks everything, and a debug
   mode compares both answers on every row.
3. The master trusts the replica: the start flag, the "don't trust" message, the
   tunable and counters.

## Consequences

Rows that pass are expected to insert at about the no-check rate at any number
of checks; a prototype doing the same work for passing rows measured ~30k
rows/s at 2, 8 and 32 checks. Failing `INSERT ... VALUES` rows never reach the
master.

Users see the same rows accepted or rejected, with the same error, at COMMIT.
One rare case changes: if a transaction also hits an error only the master can
see (for example a duplicate key), the user gets the CHECK error instead. The
transaction fails either way.

Checks that stay on the master only get the speedup of step 1.

While replicas are newer than the master, a failing UPDATE at the default level
gets "unknown osql opcode" instead of the CHECK error, because the old master
does not know the "don't trust" message. Turn the tunable off until the master
is upgraded, as with `osql_send_startgen`.

The replica copies the master's untyped comparison (`CHECK (c < 5)` rejects
`'3'`). Changing that would change which rows are accepted and is left to a
separate decision.

Revisit the function list if checks outside it, for example `json_valid`, turn
out to be common.

Open question: the master must store exactly the row the replica checked. We
went through auto-increment columns (master-only), column defaults (filled on
the replica), conversion to the stored type (sent to the master), unchanged
blobs on UPDATE (the master reruns if they changed), and writes that skip the
replica. Other paths that build or change a row on the master would break this.

## References

- Each CHECK sees the row, not the previous check's result: https://github.com/bloomberg/comdb2/pull/6572
- Tests: `tests/ddl_no_csc2.test` (`t09_check`), `tests/checkconstr.test`
