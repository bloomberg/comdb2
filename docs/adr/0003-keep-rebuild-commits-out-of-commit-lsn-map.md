# Keep schema-change rebuild commits out of the commit LSN map

## Status

Proposed — 2026-12-11

## Context

With snapshot isolation on (`utxnid_log` and `enable_snapshot_isolation`),
every committed transaction gets an entry in the commit LSN map
(`dbenv->txmap`, `berkdb/txn/txn_util.c`): utxnid → commit LSN. The entry
stays until its logfile is deleted, on the master and on every replicant.

A snapshot uses the map in `__mempv_fget()` (`berkdb/mp/mp_versioned.c`) when
it walks a page back through the log. A page version below the recovery LSN of
the snapshot's last checkpoint (`dbc->last_checkpoint_lsn`) is taken as is.
Above it, the writer is looked up in the map, and if it is not there the
record is undone.

A rebuilding schema change copies rows into an unpublished replacement table
(`convert_all_records()`, `schemachange/sc_records.c`) and commits one
transaction per row. So every rebuild grows the map by one entry per row, on
every node. Measured on a single node, `cache 512 mb`, table
`t(id int pk, k int, pad cstring(100))` with an index on `k`, peaks over the
rebuild from `comdb2_memstats` (`commit_map`) and `bdb clminfo`:

| rows | map memory | map entries | VmRSS  |
|-----:|-----------:|------------:|-------:|
|   1M |   41.40 MB |   1,000,470 | 657 MB |
|   5M |   229.9 MB |   5,002,070 | 821 MB |

None of those entries is ever needed:

- No reader can see the replacement before it is published.
- After publication, a snapshot needs no entry for a commit below the recovery
  LSN of its last checkpoint.

So if a checkpoint past every converter commit is written before publication,
every snapshot that can read the replacement takes the converter's writes as
is. That leaves two cases to handle:

- snapshots that started before publication, whose checkpoint may be older;
- replicants and recovery, which rebuild the map from the log.

## Decision

Behind one internal tunable, `sc_commit_map_skip`, default off:

1. **Skip.** A rebuild's converter commits, and their committed children, do
   not go into the map.
   - The decision is made once per schema change in `do_alter_table()`
     (`set_sc_commit_map_skip()`), under the schema lock that opens the
     replacement, and latched on the converter's transactions.
   - It applies only when all of these hold: the map is on, checkpoints are
     not disabled (`disable_ckp`), the plan runs the converter (not fastinit,
     nor a plan that rebuilds nothing), and the converter writes the schema
     change's own unpublished replacement.
   - Tables merged into the replacement (partition collapse,
     `alter ... merge`) take the owner's decision. Retroactive time
     partitioning skips too, because its future shards are new tables marked
     the same way until published.
   - A schema change resumed by a new master always skips, whatever its
     tunable, because the earlier master may have left commits out.
   - Application writes, including those made during a rebuild, logical redo
     and table upgrade never skip.
2. **Barrier.** Once all converters of the schema changes finalized together
   have finished, `sc_commit_map_barrier()` takes the current LSN, M, waits
   without the schema lock until no transaction began below M, then takes one
   checkpoint and requires its recovery LSN to be at least M. Only then is
   anything published.
   - A downgrade or shutdown leaves the schema changes to the next master,
     which resumes them and checkpoints again. `sc abort` or a failed
     checkpoint backs them out through the existing paths.
   - If a transaction still holds the checkpoint back after
     `sc_commit_map_checkpoint_timeout_ms` (default 10 minutes), the schema
     changes are released as for a downgrade and mastership is handed over
     (`bdb_transfermaster()`), which aborts the blocker. The next master
     resumes them.
   - A prepared blocker would hold back the next master too, so in that case
     the schema change fails instead. So does a master with no other node.
3. **Flag.** While the tunable is on, the commit record of a skipped
   transaction carries `TXN_COMMIT_F_SC_SKIP_MAP` (`0x100`) in its opcode.
   Replicant apply, recovery and the startup map scan leave a flagged commit
   and its children out of their maps. Every reader of a commit opcode masks
   the flags with `TXN_OPCODE()`.
4. **Guard.** The replacement, or a new shard, is marked from when it is
   opened until it is published. A snapshot-isolation transaction caches
   version 0 for a marked table, so if it reads the table after publication it
   fails with "table was schema changed" instead of reading it with an older
   checkpoint.

On a replicant, the checkpoint record is applied before the publication that
follows it in the log, and a snapshot takes its start LSN and table versions
together under the schema lock, so the same reasoning holds.

Alternatives considered:

- **Moving the entries to a side structure** keeps the same memory, just
  somewhere else.
- **A separate tunable for replicants** was dropped: one tunable is both the
  feature switch and the compatibility switch.
- **Waiting under the schema lock** could deadlock with the transactions the
  barrier waits for.
- **A background thread or a second wait for the master hand-over** is not
  needed. The hand-over runs once the request that ran the schema changes is
  done.

## Consequences

With the tunable on, the same rebuilds peak at:

| rows | map memory           | map entries      | VmRSS          |
|-----:|---------------------:|-----------------:|---------------:|
|   1M | 41.40 → **0.16 MB**  | 1,000,470 → 470   | 657 → 622 MB   |
|   5M | 229.9 → **0.77 MB**  | 5,002,070 → 2,072 | 821 → 642 MB   |

On a 3-node cluster a 5,000-row rebuild adds 15 entries on every node, against
5,015 with the tunable off.

Each schema change, or group finalized together, pays one forced checkpoint
before publication. It flushes the replacement's dirty pages (about 15 s at
1M rows; rebuild time went from about 23 s to 38 s). The next periodic
checkpoint would have done that I/O anyway.

Snapshots that started before a skipping rebuild was published fail as
"table was schema changed" if they read it afterwards. Serializable
transactions do not use the map and are not affected.

**Compatibility.** A flagged commit record has opcode `0x101`, which a binary
without this change does not take for a commit, on a replicant or in recovery.
So turn `sc_commit_map_skip` on only once every node, physical replicants
included, runs a binary with this change. Do not roll a node back while logs
written with it on still exist. Turning it off stops flagging at once.

Revisit if the forced checkpoint becomes a problem for large rebuilds, or
before turning the tunable on by default.

## References

- Implementation: https://github.com/bloomberg/comdb2/pull/6447
- Commit LSN map memory pool (`commit_map` in `comdb2_memstats`):
  https://github.com/bloomberg/comdb2/pull/6328
- Retroactive partitioning resume genid order:
  https://github.com/bloomberg/comdb2/pull/6559
- Tests: `sc_commit_map_skip`, `sc_commit_map_checkpoint`,
  `sc_commit_map_downgrade`, `sc_commit_map_merge`, `sc_commit_map_physrep`,
  `sc_commit_map_prepared`, `sc_commit_map_logical`,
  `sc_commit_map_logical_sc`, `sc_commit_map_off`
