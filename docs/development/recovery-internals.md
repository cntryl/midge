# Recovery Process

This document describes how Midge restores a trustworthy state after a restart.
The [format document](format-compatibility.md) defines the objects named here.

## Recovery Goals

Recovery must satisfy three requirements:

1. restore every write that crossed its durability boundary
2. never apply part of a WAL frame or part of a transaction
3. restore exactly the state that the selected root names, or refuse to open

Recovery never searches for a state. It does not list a directory or bucket to
find history, choose between copies, or shorten damaged data.

## Local Startup

1. Read `NAMESPACE`, `FORMAT` and `ROOT`. A directory with files but without a
   FORMAT 12 namespace fails with `CompatibilityError`.
2. Read the manifest, intents and WAL history that the root names. Check the
   identity, length and digest of each one.
3. Replay the sealed segments in order and then the active segment, up to the
   exact length in the root. Skip transactions that the flush frontier of their
   family already covers.
4. Take the writer lease. Read the root again under the lease lock. A changed
   root restarts the check.
5. Complete each verified flush or compaction that has an intent.
6. Reserve new sequence and segment IDs in a new root. IDs that an earlier
   writer reserved are never used again.
7. Open a new active segment and accept writes.

A missing or changed object is `Corruption`, and the open fails. Nothing is
changed or deleted.

### Bytes after the selected length

The root names the exact durable length of the active segment. Bytes after this
length belong to writes that were not confirmed. Recovery ignores them, so a
torn final append needs no repair. Damage before this length is corruption.

## Cloud Startup

1. Read `NAMESPACE` in the control prefix. Without one, every configured prefix
   must be empty, and Midge creates a new database.
2. Read the control object and the root that it names. Check the root, manifest,
   intents, history pages and tables against their recorded object versions.
3. If the local cache belongs to this database, prove that the cloud root which
   it extends is an ancestor of the selected root. Then recover its private WAL
   suffix. A cache of another writer is refused.
4. Upload the recovered suffix and take the lease in one conditional
   replacement of the control object. The new owner and the recovered segments
   become visible together.
5. Replay the rows that no flush frontier covers.

If the previous writer stopped without a release, startup waits until its lease
and the clock skew allowance have passed. The live writer can delete an object
just after it selected another root. A reader therefore reports corruption only
if the same selection shows the damage twice.

## Flush and Compaction

1. Write and sync the new table.
2. Publish a root whose intents name the inputs and the verified outputs.
3. Publish a root that adds the outputs, removes the inputs, advances the flush
   frontier and completes the intent.
4. Delete replaced files later, when no reader can use them.

| Interrupted | State after restart |
| --- | --- |
| Before step 2 | The inputs stay selected. The new table is an unreferenced file. |
| Between steps 2 and 3 | Recovery checks the outputs and completes the edit. |
| After step 3 | The outputs are selected. The inputs may still be on disk. |

If the result of a root replacement is unknown, the writer stops and does not
guess. The next open reads the root that was in fact selected.

## Deletion

A writer deletes only objects that it can prove were replaced:

- a confirmed root no longer names the object
- no snapshot, backup or inspection in this process can read it
- the length and digest match the recorded ones, and in the cloud the version
- in the cloud, the private cache has durably moved past the root that used it

In every other case the object stays. This includes objects of an earlier
writer and unreferenced files after a crash. Storage can leak this way, but live
data cannot be lost.

## Damaged Databases

There is no salvage mode for a writable database. `midge salvage` reads a
stopped local copy and exports the records that it can prove. See the
[verification guide](../user-guides/verification.md#read-only-format-12-salvage).

## Incident Review Checklist

1. Which write option acknowledged the write in question?
2. Which generation does the root name? `midge verify --json` reports it.
3. Is the sequence of the write at or below the recovered WAL boundary?
4. Were intents pending when the process stopped?

`engine.metrics().get_recovery_metrics()` shows the replayed records and the
duration of each phase.

## Related References

- [architecture.md](architecture.md)
- [storage-invariants.md](storage-invariants.md)
- [testing.md](testing.md)
