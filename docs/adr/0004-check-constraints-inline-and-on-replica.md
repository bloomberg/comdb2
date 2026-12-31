# Run CHECK constraints inline on the master and on the replica

## Status

Accepted — 2026-12-30

## Context

Before the master writes a row to a table with CHECK constraints, it runs one
small internal query per CHECK. The thread that applies the transaction does
not run that query itself. It hands each CHECK to the SQL thread pool, one at a
time, and waits for the answer before it sends the next one. The hand-off and
the wait cost about 25 µs per CHECK per row. The same CHECK run on the applying
thread costs about 1 µs. A script that inserts 50,000 rows into a table with 2
CHECKs took 2.09 times as long as without the CHECKs.

All of this work is on the master, which is the one node every write goes
through. The replica that ran the INSERT already has the row in the exact bytes
the master will check: the master checks the row the replica sends, except for
an auto-increment value, which only the master assigns. So the replica can run
the same CHECK code on the same bytes and get the same answer, as long as the
answer does not depend on which node runs it.

A row that fails a CHECK makes a full trip to the master today: the replica
sends it, the master runs the CHECK, and the master fails the transaction.

## Decision

1. **Inline on the master.** The thread that applies the transaction runs each
   CHECK itself. For every table it has written to, it keeps one prepared
   statement per CHECK, on its own SQLite handle with its own memory pool. The
   kept statements don't use the normal 10-entry statement cache, which with
   more than 10 CHECKs drops each statement before it runs again. Tunable
   `check_constraints_inline`, on by default; off hands each CHECK to the SQL
   thread pool again. A CHECK that calls a Lua function fails with error 304,
   as it does today. Like the pool path, it opens and prepares the statements
   without taking the schema lock: the applying thread may already hold it for
   writing, in a transaction that also changes a schema.

2. **"Passed" bits from the replica.** With `check_constraints_on_replica` on,
   the replica runs the master's CHECK code on each row it sends, and sends one
   bit per CHECK the row passed in a new `OSQL_CHECKS` message before the row.
   The master skips each CHECK whose bit is set and runs the rest. This works in
   every isolation level: rows kept on the replica until COMMIT carry their bits
   with them. When the master reorders a transaction's operations
   (`reorder_socksql_no_deadlock`), the replica sends no bits, because the
   master would no longer apply each bit to the row that follows it. A CHECK
   gets no bit when its answer can differ between nodes:

   - it calls a function whose result does not depend only on its arguments
     (`now()`, `random()`, `guid()`, Lua functions); built-ins such as
     `lower()` and `abs()` are fine;
   - its table has an auto-increment column;
   - it is past the 64th CHECK of the table.

   A replica that loaded an older schema sends an older table version, which the
   master already refuses (it reruns the transaction), so a bit never applies to
   a different CHECK. Writes that do not come from a replica's SQL (FK cascades,
   schema-change copies, non-SQL writes) carry no bits and are always checked.

3. **Early reject on the replica.** When a row fails a CHECK that has a bit, the
   master is sure to fail it too. For an INSERT in the default isolation level
   that is the first thing the transaction sends, the replica ends the statement
   with the master's error (rc 403, same text) and sends nothing more. It does
   this only after the write permission and the transaction size checks, so
   those errors still come first. It does not do it:

   - when anything was sent before the INSERT (an earlier row, DDL, a remote
     write) or SELECTV ranges are waiting for COMMIT: the master may fail an
     earlier operation first, with a different error, or rerun the transaction;
   - with `reorder_socksql_no_deadlock` on, for the same reason;

   - for an UPDATE: if the master finds the row changed, it rebuilds the update
     from fresh data, which may pass;
   - in the other isolation levels: a later statement in the transaction can
     still change or delete the row before COMMIT;
   - for a statement run from Lua (stored procedure, trigger, Lua function), or
     a write pushed from another database's transaction: the caller can ignore
     the error and commit its other rows, where the master fails them all;
   - while a transaction is rerun after a conflict at COMMIT;
   - with `check_constraints_master_recheck` on.

4. **Rollout.** `check_constraints_on_replica` is off by default. A master
   without this change fails a transaction that carries `OSQL_CHECKS`, so it is
   turned on only once every node runs the new build.
   `check_constraints_master_recheck` (off by default) makes the master run every
   CHECK anyway, log any row where a CHECK the replica said passed fails, and
   stops replicas rejecting rows; it is for checking a rollout.

CHECKs keep comparing values without column types, so the text `'3'` fails
`CHECK (c < 5)`. This has the same cause as the index bug fixed in #6576.
Changing it changes which rows are accepted, in both directions, so it needs a
separate decision.

## Consequences

Measured on a 4-node Docker cluster, one client on a replica, a table with 2
CHECKs (one 50,000-row INSERT, and single-row INSERTs):

| Case (median of 5 rounds) | No CHECKs | Pool (old) | Inline | Inline + replica |
|---|---|---|---|---|
| 50,000-row INSERT, CHECKs pass | 1.9 s | 10.9 s | 1.9 s | 2.4 s |
| 50,000-row INSERT, CHECK calls `now()` (replica can't decide) | — | 9.0 s | 2.1 s | 2.5 s |
| Single-row INSERTs that fail a CHECK, rows/s | — | 685 | 1,205 | 4,525 |
| Master CPU per failing INSERT | — | 730 µs | 393 µs | 7 µs |

Single-row INSERTs that pass were within noise of each other (650–960 rows/s
in every mode), because each one is mostly client round trips. In the
50,000-row INSERT, replica mode is slightly slower than inline: the replica
runs the CHECKs while the client waits, and the master work it saves is small
once the CHECKs run inline. These are Docker numbers and vary by up to 2x
between rounds.

- A row that fails a CHECK in the first INSERT of a transaction no longer
  reaches the master in the default isolation level, so that bad INSERT costs
  the master nothing.
- The error comes at the INSERT instead of at COMMIT. Within a transaction in
  the default level, a statement after the failing INSERT no longer runs.
- After an ALTER that drops or loosens a CHECK, a replica that has not loaded
  the new schema yet can still reject an INSERT the master would now accept,
  until it does.
- A CHECK the replica cannot vouch for (`now()`, auto-increment tables) runs on
  both nodes: the replica spends the CPU and the master still runs it.
- Each master thread keeps one statement per CHECK per table it has written to,
  and drops them after a schema change or when the thread exits.

## References

- Each CHECK result no longer overwrites column 0:
  https://github.com/bloomberg/comdb2/pull/6572
- Column types for index WHERE and index expressions:
  https://github.com/bloomberg/comdb2/pull/6576
