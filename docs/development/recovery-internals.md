# Recovery Process

This document describes how Midge restores a trustworthy state after restart and how it handles interrupted publication work. It is written for contributors and early adopters performing incident review.

## Recovery Goals

Recovery must satisfy three requirements:

1. restore every write that crossed the relevant durability boundary
2. never apply a partial WAL frame or partial transaction
3. treat manifest-visible SST state as authoritative unless publication replay proves a newer durable state

## Startup Sequence

At `Engine::open()`, local recovery proceeds in this order:

1. acquire the single-writer lease
2. load manifest state and published SST metadata
3. determine the last durable publish sequence
4. replay WAL files into memtables
5. replay intent-log entries for interrupted flush or compaction publication
6. finalize health state and expose recovery metrics

This order matters:

- manifest state defines the currently published SST set
- WAL replay restores newer committed state that has not been SST-published
- intent replay resolves interrupted publication transitions without guessing

## WAL Replay Rules

Midge replays WAL segments in order and then replays the active WAL file.

### Valid records

- applied in sequence order
- written into recovered memtables by column family
- incomplete transactions are dropped unless a matching commit marker exists

### Truncated tail

If the active WAL ends with a typed incomplete-tail condition beyond byte 0:

- the valid prefix is kept
- the truncated tail is discarded
- recovery continues

Replay itself never modifies the file, so `midge verify` stays read-only. Before
the local engine reopens `wal.log` for append, it truncates the file to the
verified prefix and fsyncs it. Without this, new frames would land after the
torn bytes, and the next recovery would see mid-file corruption instead of a
tail. If the truncation fails, the open fails under both recovery policies.
Cloud recovery applies the same truncation to its local active WAL.

This includes a partial final header or payload with no verified frame after it,
and an all-zero final region left by file preallocation. These are the expected
shapes of a torn or unwritten final append. Recovery does not infer this state
from error-message text.

If a declared payload length overruns EOF but the bytes it would otherwise hide
contain a CRC-valid, decodable WAL frame, the length field is corrupt rather
than a final torn append. Strict recovery fails; salvage recovery retains only
the verified prefix and reports degraded health.

### Oversized records

Replay decompresses a record VALUE under a fixed 64 MiB ceiling
(`WAL_MAX_VALUE_LEN`). The writer enforces the same ceiling on the
uncompressed VALUE, including a whole transaction batch, before any byte is
written, and rejects the commit with `ResourceLimit`. Compression can shrink a
frame below the frame limit, so checking only the frame would let an
acknowledged record fail every later replay.

### Partial WAL entry

If a frame header or record body is incomplete:

- the partial record is never applied
- strict mode accepts only the salvageable trailing-tail case
- salvage mode can keep the valid prefix and continue in degraded state

### Corrupted first frame or non-tail corruption

If corruption is detected at byte 0 or inside the non-tail durable prefix:

- strict recovery fails open
- salvage mode may keep the valid prefix and mark the engine degraded

## Manifest Journal Tail

Each manifest journal append ends with a CRC-checked fsync marker. Replay keeps
edits only up to the last marker. A record at EOF whose header or payload is
incomplete, or an all-zero final region left by an unsynced append, is a torn
final append, and the next append rewrites the journal to the last marker.

Writeback is per page, so an unsynced append that crosses a page boundary can
persist its first page and the new file length without a later page. That
page reads as zeros: the record frames a complete extent but fails its CRC.
Replay treats such a record as a torn final append when a page boundary
inside it begins a zero run that reaches the next boundary or the record's
end, and no verified fsync marker follows except the append's own, ending
the file (#1251). A CRC mismatch without such a zero page, or with more
markers after it, is corruption: a later completed sync made it durable.

This rule needs proof that the journal belongs to durable history. Normally
that is a verified marker before the record. A checkpoint empties the journal,
so the first append after it has none. Replay then accepts a lost page in the
first record only if a valid snapshot is beside the journal and the edit id of
the append, from its marker or its first bytes, is at most one above the edit
id that the snapshot covers (#1355). Without a snapshot, with a higher id, or
with an id that cannot be read, the damaged first record is corruption.

The record CRC covers only the payload, so a corrupt length field looks the
same as a torn payload. If the bytes that length would swallow contain a
verified fsync marker, the length is corrupt: durable edits follow it. Replay
then fails with corruption instead of treating it as a tail, and the journal
is never truncated past those edits.

## Strict vs Salvage Recovery

### Strict

Use strict recovery when the engine should refuse to open unless it can establish a trustworthy state.

Strict mode:

- rejects non-salvageable WAL corruption
- rejects unrecoverable manifest or intent-log publication ambiguity
- refuses a local database that has lost its WAL (#1340). A first open creates
  `wal/` before the `FORMAT` marker and `wal/LEDGER` before any metadata
  changes, so a marker without the directory, or recorded metadata without the
  ledger, means that something outside the engine removed the WAL. The refusal
  creates nothing, so the next open does not take the database for a new one.
  An interrupted first open, a database whose writes all skipped the WAL and a
  cloud cache without a WAL still open. A database that never flushed, whose
  `wal/` was emptied rather than removed, cannot be told from an interrupted
  first open and opens as new
- surfaces a recovery failure instead of silently continuing

### Salvage

Use salvage recovery when the operator would rather keep the valid prefix than fail open.

Salvage mode:

- keeps the valid WAL prefix when possible
- starts a new WAL for a local database that has lost its own, above every
  sequence the manifest names, and reports degraded health
- replays a sealed segment that is shorter than its persisted sync floor
  record by record, as it does one of full length, and stops after the last
  record that verifies; strict recovery refuses such a file before reading it
- when WAL replay stops at a corrupt frame, moves every WAL file it did not
  reach into `wal/salvaged-<millis>/` (the file holding the corrupt frame is
  copied there in full, then truncated to its replayed prefix) and raises the
  recovered sequence above what those files hold, so new writes never land
  behind the corruption or reuse its sequences
- can stop at any point and be repeated. Until the WAL ledger records the
  set-aside, strict recovery keeps refusing and the next salvage keeps the
  same prefix. The persisted sync floor counts record bytes, so the footer
  that an interrupted salvage wrote after a shortened prefix never makes the
  segment look complete
- on cloud storage, cuts a damaged open segment in place after copying the
  whole file to `wal/<segment>.salvage-retained`. The copy is durable before
  the WAL ledger records the cut, because that record lets any later open,
  strict or salvage, finish the cut. If the copy cannot be made, the open
  fails and the segment stays as it is
- on cloud storage, leaves the objects of the WAL segments it set aside at
  `wal/epochs/<epoch>/<segment>.wal` and names their ids in the publication
  catalog. Cleanup of retired WAL never deletes them, also after a reopen or
  with another writer; an operator who no longer needs them deletes them by
  hand. If an older release salvaged the database, the catalog does not say
  which ids it dropped, and cleanup keeps every WAL object of that time that
  it finds
- keeps the durable manifest journal prefix up to the last fsync marker
  before a corrupt record, copies the corrupt journal to
  `manifest.journal.corrupt.<millis>`, and checkpoints the salvaged manifest
  into a fresh snapshot so later journal appends work again
- copies a FORMAT 9 intent log that does not replay to
  `intent_log.json.corrupt.<millis>` and replaces it by an empty one, so later
  flushes work and the next strict open succeeds. No entry of the damaged log
  is replayed. If the repair fails, for example on a full disk, the open
  continues with no intents and the damaged log stays in place: flushes then
  fail until another salvage open repairs it
- preserves authoritative pre-publication SST state if interrupted output cannot be safely published
- never deletes SST files missing from the recovered manifest; a salvaged
  manifest may be a fallback or truncated replay, so startup residue cleanup
  moves them into `salvage-retained/<millis>/` and logs them for operator
  review. Startup cleanup never deletes anything under `salvage-retained/`,
  so a later strict open cannot remove them either
- for an existing database, requires a readable persisted manifest snapshot
  (or the legacy manifest when no snapshot exists) as family and frontier
  authority. If that base is unreadable, salvage returns `Corruption` and
  leaves SST files in place; it does not infer family IDs or frontiers from
  filenames
- marks the engine degraded or in salvage mode for diagnostics

## Flush Recovery

Flush is a staged publish workflow:

1. freeze memtable
2. write SST output
3. record output durability in intent state
4. publish the new SST to manifest state
5. clear the intent

### Interruption cases

#### Crash before SST finalize

- no new SST becomes authoritative
- WAL-backed state remains authoritative
- restart recovers the data from the WAL durable prefix

#### Crash after SST durable but before manifest publish

- the new SST may exist on disk
- it is not authoritative yet
- recovery uses the flush intent to either publish it safely or remove it
- reads must continue to reflect the old authoritative state until publication completes

## Compaction Recovery

Compaction follows the same publication pattern with a different state transition:

1. read manifest-visible input SSTs
2. write replacement SST outputs
3. record compaction output durability in the intent log
4. publish the manifest batch that removes inputs and adds outputs
5. delete obsolete input SSTs

### Interruption cases

#### Crash after output durable but before manifest publish

- input SSTs remain authoritative
- replacement SSTs must not be used for reads yet
- an `OutputDurable` intent is rolled back and its non-authoritative output is removed
- a `ManifestPublished` intent may complete the replacement batch
- if the manifest journal already contains the whole batch, that durable authority wins even if the intent phase update was interrupted

#### Crash after manifest publish but before input cleanup

- replacement SSTs are already authoritative
- old input SSTs are obsolete but may still exist on disk
- recovery or later GC deletes the obsolete files idempotently

#### Column family dropped after a metadata-only move failed

- a move that failed keeps its intent until the next open
- a local drop of the family forgets that intent. If it cannot, or the
  database is cloud backed, the intent outlives the family
- recovery discards a move whose column family is gone: the drop already owns
  its files, and a move writes none, so nothing is orphaned or brought back
- a move whose sources left the manifest while their family is still live is
  corruption, and recovery refuses it

## Incomplete SST Handling

Midge treats manifest visibility, not raw file presence, as the authority boundary.

- orphan SST files are not automatically trusted
- flush or compaction outputs require matching publish state before they become authoritative
- interrupted output files may be deleted during recovery if publication never completed

## Incident Review Checklist

When investigating a crash or restart, answer these questions in order:

1. Which write mode acknowledged the missing or present write?
2. What was the last published manifest sequence?
3. Did WAL replay recover the write sequence?
4. Was there an outstanding flush or compaction publication intent?
5. Did recovery open in strict or salvage mode?

The recovery counters exposed by `engine.metrics().get_recovery_metrics()` should confirm which replay paths ran.

## Related References

- [architecture.md](architecture.md)
- [storage-invariants.md](storage-invariants.md)
- [testing.md](testing.md)

## Per-family replay authority and SST name reservations

Recovery validates complete WAL replay units before selecting them by the
transaction commit sequence and that family's persisted flush frontier. A unit
whose commit is already covered is skipped as a whole; a newer unit is replayed
as a whole, including operations whose own sequences are older. Dropped families
are skipped permanently. A missing family frontier is corruption under both
strict and salvage recovery. No SST value lookup or proof cache decides replay.

The manifest default family starts at zero. Flush publication durably pairs its
SST with the frozen commit boundary, including best-effort writes. Compaction and
reclamation preserve this authority even after every SST has disappeared. Local
retirement uses this local durable view; remote retirement uses only a validated
committed shared generation and persisted sealed segment family summaries.

Each participating column family consumes a replay-local contiguous name range.
Its length is `max(1, max_memtable_encoded_bytes /
max(1, target_memtable_encoded_bytes))`. Recovery persists and mirrors the
exclusive high-water mark before consuming a name. Restart discards unused
names; checked addition rejects sequence exhaustion before an upload. Flush
publication preserves the maximum reserved sequence in its journal and snapshot.
Every checkpoint still uses the existing lease, intent, SST upload, manifest,
and cloud metadata barriers, with serialized publication and installation.

The 0.5.0 candidate reserves ordinary runtime flush names ahead in blocks of 16.
Background progress prewarms live families and starts another reservation when
eight names remain. Its exact epoch completion admits the new bound; a queued
or failed mirror does not admit names. Only one metadata mirror runs at a time.
A reservation that finds another one running writes no journal edit and counts
no failure; the run loop tries it again when that mirror ends. Only a failed
reservation starts the retry delay. Output launch consumes already admitted
names without a journal append or cloud mirror. Exhaustion retains the output
and waits for the owned asynchronous reservation. Compaction identities still
follow the global WAL sequence, so arbitrary sequence jumps can require this
asynchronous fallback; this candidate does not claim every compaction launch
finds an ahead-reserved block. Recovery's reservation barrier remains separate.

The `midge::recovery` tracing target reports durable `name_reservation`
publications and separate
`recovery_checkpoint_reservation`, `recovery_checkpoint_construction`,
`recovery_checkpoint_publication`, and `recovery_checkpoint_installation` times.
The operational qualification collector also records provider requests and
transferred bytes. `MIDGE_QUALIFICATION_MEMTABLE_BYTES` optionally sets a
qualification-only memtable target and records it in the profile. Use the same
value on both builds when comparing reservations: the original 128 MiB profile
has a range length of one; a 1 MiB target exercises amortized reservations.
