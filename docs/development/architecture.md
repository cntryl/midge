# Storage Architecture Overview

This document is the storage-engine map for Midge as a supported pre-1.0 crate.
It focuses on the parts that control durability, crash recovery, and read
correctness rather than the full runtime feature set.

For visual diagrams of the module boundaries and data flows, see [architecture-diagrams.md](architecture-diagrams.md).

## Purpose

Midge is an embedded LSM engine with four storage-critical subsystems:

- WAL: accepts committed writes before they are flushed
- Memtable: holds the newest ordered state in memory
- SST files: immutable durable files used for reads and compaction
- Root, manifest and intents: publish durable file-set changes and recover interrupted flush or compaction work

The core trust model is:

1. A write is acknowledged at a defined durability boundary.
2. Recovery rebuilds in-memory state from the durable prefix.
3. Flush and compaction publish new SST state atomically or leave the previous state authoritative.

## Write Path

```text
write
  -> WAL
  -> memtable
flush
  -> SST
compaction
  -> partitioned replacement SSTs (or same-level overlap repair)
```

### Commit flow

1. `Transaction::commit` validates the options and selects the action for the transaction shape. A read-only transaction releases its snapshot. An empty read-write transaction takes an explicit local barrier only for a local `strict()`.
2. Resident and spilled submissions share the same preflight and response handling. Caller-side slowdown is advisory. The event loop checks writer authority and admission before work enters the WAL. A drained request rechecks authority before it joins a batch.
3. The WAL actor allocates sequences and appends records for writes, except for `best_effort()`. The event loop applies the writes, publishes the affected family snapshots and releases the applied sequence before replying.
4. A local `strict()` write has its fsync by application. A cloud `strict()` write then requests a seal and waits for acknowledgement. An assertion-only transaction performs runtime validation and takes the requested covering barrier without a new WAL record.

The event loop visits family and cloud pressure sources once per probe. A
write hint can stop at the first blocker. A diagnostic probe collects all
causes. An unanswered probe conservatively rejects the new submission.
The applied sequence in `SnapshotCache` supplies the acquisition floor.
The registry protects that floor until the reader registers its pin.

### What the caller sees

- New reads observe the committed sequence once the runtime updates the memtable.
- Durability depends on the chosen write option, not just visibility.
- Flush and compaction are background publication steps; they do not redefine the meaning of an earlier commit acknowledgment.

## Storage Layout

For local storage, Midge persists a database directory containing:

- `ROOT`: the current selection, replaced atomically
- `MANIFEST-*`, `INTENTS-*`, `HISTORY-*`: immutable metadata that the root names
- `WAL-*`: the active WAL segment and sealed segments that replay needs
- `*.sst`: immutable SST V12 files from flush and compaction
- `.midge_leader`: epoch, holder and timestamps of the filesystem lease

The [format document](format-compatibility.md#current-database-format) defines
each file and its cloud counterpart. The recovery contract is:

- The root names the exact state. Anything it does not name is not part of the
  database.
- Manifest state identifies which SST files are authoritative for reads.
- An intent names a prepared flush or compaction, so recovery can complete it.

## WAL

The WAL is the first durable landing zone for writes in local durable modes.

### Responsibilities

- preserve operation order with sequence numbers
- detect torn or corrupted frames during replay
- provide a durable prefix that recovery can trust
- link each segment to the exact bytes of the segment before it

### Replay rules

- The root names the sealed segments, their order, and the durable length of the
  active segment. Bytes after that length are not part of the database.
- Transactions are applied completely or not at all.
- Damage inside the selected bytes fails the open.

### Dependency boundary

- `cntryl_midge_durability::selection` owns the root, catalog, WAL history and
  recovery. `selection::local` implements them on a filesystem, and
  `selection::remote` on object storage with a conditional control object.
- WAL replay depends on the read-only `io::ReadFs` and `io::File` abstractions.
  A replay view cannot change what it reads.
- `crates/storage` provides object I/O, exact object versions, conditional writes
  and local space budgets. It does not know the WAL, SST or manifest formats.
- The engine runtime prepares tables and schedules work. It changes the database
  only through a selection writer.

For cloud storage, an upload worker writes each sealed segment and verifies it.
The selection writer then publishes a root that names it, and only that advances
the durability waiters. Flush and compaction outputs follow the same rule.

The provider configuration exposes explicit S3 credentials, environment credentials,
shared profiles, and an AWS-only default chain. Azure supports shared key, SAS, and
identity credentials; GCS supports HMAC, service-account, authorized-user, and
bearer credentials. The storage provider consumes the selected source; no
credential material belongs in a manifest or SST.

## Memtable

The memtable is the newest readable state.

The ordered skiplist implementation lives in the lower `memtable` module. Public scan contracts are the `ScanIterator` types re-exported from `engine`; `iterators` is only an internal bench shim over the memtable skiplist. SST construction consumes the memtable directly; SST and iterator modules do not depend on each other.

### Responsibilities

- apply committed puts, deletes, and range tombstones in sequence order
- serve reads before data reaches SST files
- freeze into an immutable memtable before flush

### Lifecycle

- `Active`: receives new committed writes
- `Immutable`: frozen and waiting to flush
- `Published`: removed once its SST output is durably published

## SST Files

SST files are immutable sorted files used for durable reads and compaction.

### Responsibilities

- store flushed or compacted key ranges durably
- preserve sequence metadata for read resolution
- remain immutable once published into the manifest

### Read resolution

Reads combine:

1. active memtable
2. immutable memtables
3. manifest-visible SST files

Sequence order, tombstones, and range tombstones determine the visible value.
With cloud storage, SST readers fetch ranges of the exact selected object version
and can keep blocks in a local cache. The runtime quarantines any complete-bound
L1+ overlap from indexed selection until repair publishes a replacement.

## Flush Publication

Flush is a two-step operation:

1. write a new SST file from an immutable memtable
2. publish that SST into manifest state

If Midge crashes between those steps, recovery reads the intents that the root names. It completes a prepared flush whose output it can verify. The old state remains valid until the root changes.

That is why a failed flush must not expose an orphan SST as committed durable state.

Flush and compaction completions can resume the same manifest publication
turn or reacquire a free turn after detached I/O. They defer behind another
owner. The flush actor checks the exact immutable identity and worker phase.
Compaction verifies the token and phase against its pending slot, which
retains the gate owner. A stale receipt cannot settle another publication.

## Compaction Publication

Compaction also separates output creation from publication:

1. read manifest-visible input SSTs
2. write replacement SST outputs
3. publish the replacement file set to the manifest
4. delete obsolete input SSTs only after the replacement state is durable

If a crash happens before a root names the outputs, the inputs stay authoritative and the outputs are unreferenced files. If a root already names the prepared outputs in an intent, recovery verifies them and completes the edit. A single root change then adds the outputs, removes the inputs and completes the intent.

Compaction workers are transient executors. They must receive plans that are already safe to publish: the event loop/`RuntimeState` scheduling boundary assigns compaction output identity and the current snapshot horizon before a worker starts. Raw plans returned by the strategy layer use `output_seq == 0` as an unpublishable placeholder and must not reach actor execution directly.

An underfull L1+ level can still need maintenance when complete key bounds
overlap or three files share an inclusive endpoint. The picker selects the full
connected component for same-level repair before work depending on that level's
ordering. Large components are merged through bounded local scratch runs that
remain outside manifest authority. Ephemeral-cache mode uses its reserved
staging allowance; local-only mode admits at most one eighth of the current
free space on the SST filesystem. This is a finite snapshot admission, while
write failures still retain authoritative inputs. Repair preserves versions
and range tombstones without tombstone GC, then uses the same intent and manifest
publication sequence as ordinary compaction. A failed worker or a publication
failure before an intent becomes ambiguous retains the old authoritative inputs
and keeps reads conservative; the next repair check is deferred by the existing
30-second maintenance interval. If an intent may have reached durable storage,
compaction is fenced until recovery reconciles it. Once the manifest switches
to the replacement set, recovery completes cleanup instead of retrying the
repair.

## Recovery Sequence

At open, Midge reads the root, checks every object that it names, replays the
selected WAL, takes the writer lease and completes prepared edits. It then
reserves new IDs and accepts writes.

See [recovery-internals.md](recovery-internals.md) for the failure-mode details.

## Storage-Critical Code Map

Use this reading order if you are auditing correctness:

1. `crates/midge/src/engine/mod.rs`
   Engine open, public durability surface, verification APIs
2. `crates/durability/src/selection.rs`
   The root and its references
3. `crates/durability/src/selection/local/open.rs` and `local/journal.rs`
   Local recovery, WAL append and root replacement
4. `crates/durability/src/selection/remote.rs` and `remote/cache.rs`
   Cloud control object, writer fencing and private cache recovery
5. `crates/durability/src/selection/catalog.rs`
   Families, flush frontiers, tables and intents
6. `crates/midge/src/runtime/actors/wal.rs`
   Commit-time WAL append and durability frontiers
7. `crates/midge/src/runtime/actors/flush.rs` and `actors/compaction.rs`
   Table output and publication hand-off
8. `crates/midge/src/runtime/event_loop/mod.rs`
   Scheduling and runtime orchestration

## Audit Checklist

When evaluating Midge for early adoption, verify that the following questions are easy to answer from code and tests:

- When does `commit()` return for each write mode?
- What state is authoritative if the process crashes mid-flush?
- What state is authoritative if the process crashes mid-compaction?
- Which errors mean corruption, recovery failure, or operator-actionable space pressure?
- Which tests prove the guarantees you care about?

For the invariant list that defines “correct enough to try,” see [storage-invariants.md](storage-invariants.md).
