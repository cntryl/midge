# FORMAT 12 and SST V12 implementation plan

**In development, unqualified.** Deliver the ten changes below in one coordinated PR, starting
from `5080be907835110f1ddca55d798e17f2fc6103f7`. The
[current formats](format-compatibility.md) and [current write guarantees](../user-guides/transaction-durability-contract.md)
remain in force until the cutover. Preliminary timings from a busy host
are directional only. Release qualification still requires idle-host runs.

Start fresh. The development build will create and open FORMAT 12 only, with SST V12
only. No upgrade, dual reader, legacy writer, in-place conversion or automatic
reset. Refusing a store never grants permission to erase it. Keep old deployments,
their binaries and their backups separate.

## Development status

[PR 1457](https://github.com/cntryl/midge/pull/1457) switches the engine to
FORMAT 12 and SST V12 for Midge v0.12.0. Older formats require a logical export
and import. The engine persists an exact WAL sync boundary
for each durable group and waits for local durability on `cloud_async()`.
The delayed sync proof option and the experimental SST point repacker have
been removed.

The [local opener](../../crates/durability/src/selection/local/open.rs)
requires an empty directory or an exact FORMAT 12 marker, local namespace
and verified selection. It recovers the selected rows before acquiring a
lease, rechecks the root under the lease lock and reserves fresh IDs.
The checked opener uses a single filesystem lease for the holder, epoch,
validity window and journal. A live incumbent can renew and append after
a refused second open. On takeover, any verified prepared edits are
completed before replay is returned to the runtime. Replay is filtered
again at the installed family frontiers. This keeps unlogged rows in a
prepared flush and excludes WAL rows that the new table already covers.
The [local journal](../../crates/durability/src/selection/local/journal.rs)
publishes immutable manifest and intent
references with the selected WAL, rotates, replays and reserves fresh IDs
after takeover. Its [catalog](../../crates/durability/src/selection/catalog.rs)
tracks family incarnations and prepared outputs. A single edit can install
verified tables, retire inputs and complete an intent. Flush preparation
requires a [verified frozen output](../../crates/durability/src/selection/table/flush.rs).
The V12 verification walk matches all point versions, expiry and range
tombstones against the frozen source. The journal checks that source
against the selected WAL and rechecks it before staging an intent.
Retirement advances the anchor across a contiguous covered prefix and
retains the old files.

Local [backup and restore](../../crates/durability/src/selection/local/cut.rs)
copy one verified selection to an empty destination. Backup publishes a
`CUT` marker last. Restore rechecks the copy before publishing `ROOT`.
The WAL worker can capture a verified generation for copying while later
writes and catalog changes continue. The copy stops at the captured offset,
even if more records are appended to the same file. For a local `CUT`,
`Engine::restore_backup` verifies merged family reads in a staging directory
before publishing it. On a selected local runtime, the backup barrier now
syncs the journal and captures the applied frontier. A skipped reservation
does not count as a committed transaction. An ordinary online inspection
verifies the exact selected root without forcing a sync of buffered writes.
Release qualification includes the public backup and verification paths.

Local `verify` inspects the selected history without acquiring a writer lease.
The [salvage command](../user-guides/verification.md) exports complete WAL
transactions and raw versions and range tombstones from selected V12 tables.
It omits the entire extent of a damaged table and reports unknown visibility.
Use `--wal-only` to inspect the WAL independently of the table catalog.

The [cloud backup and restore](../../crates/durability/src/selection/remote/backup.rs)
operations copy a verified cut into a separate prefix. They bind the copied
manifest, intents, sealed WAL and tables to destination object versions and
publish the released control record last. The backup role permits restore
and rejects writer acquisition. Copies charge a resident object and transfer
buffers to the supplied budget. Only remote selections are included.
The active cloud backup barrier drains the private WAL first and refuses
unflushed, unlogged rows. After the barrier releases, the copy uses the
captured root and provider generation even if more writes have committed.
The public host-path backup API captures local and simulated-cloud cut
directories. For an externally restored provider backup,
`Engine::restore_provider_backup` verifies the copied state and binds it to
new provider versions in a separate empty destination.

The selected runtime's [online inspection](../../crates/durability/src/selection/remote/inspect.rs)
checks the shared chain, the private suffix and the selected V12 tables.
It excludes the shared overlap, unused reservations and buffered writes.
It never requests a seal. A changed provider revision invalidates the pass,
including a renewal during verification. A cloud report remains
`authoritative: false`.

The [cloud control store](../../crates/durability/src/selection/remote.rs)
checks the same manifest and intent model, including on takeover. Family
changes and ID reservations return only after conditional publication.
A handoff consumes the incumbent and names one target and one final cut.
The target checks that offer and conditionally accepts it. A unique attempt
ID distinguishes identical competing requests even if a reply is lost.
Release and handoff require the private cache to close with an empty
active segment and a sealed tip matching the shared chain. The selected
runtime drains the final segment and checkpoints families with unlogged
rows before clean release. It refuses release after a committed table
change fails to open. The parked writer can hand its exact drained cut to
the named target. Cancellation before submission resumes service. Once
submission wins, a lost receipt retires the incumbent. The recipient
validates the offer again after claiming an empty cache and before the
ownership update. The public [planned writer handoff](../user-guides/transaction-durability-contract.md#planned-writer-handoff)
requires a fresh, empty replacement cache in cloud mode.

Both journals can extend sequence and segment reservations without selecting
buffered data. [Cloud upload workers](../../crates/durability/src/selection/remote/uploads.rs)
can stage sealed segments independently under a confirmed reservation.
The writer accepts only the next link. An ordered private barrier rotates
a populated log and returns the immutable prefix to the uploader. Later
appends can continue. A retry verifies an existing upload before selecting
it. An idle drain consumes no segment ID. The
[remote replay path](../../crates/durability/src/selection/history/cloud.rs)
checks the entire chain before delivering records.

The [private cache](../../crates/durability/src/selection/local/journal/cache.rs)
uses one confirmed reservation. Each selected cloud writer must also hold
the exclusive filesystem lock for its cache. A process can lose the cloud
grant while its workers still use local files. The engine retains the lock
through cleanup. Another process must wait for release before it can take
over that directory. A fresh cache claims the empty namespace before
creating the lock file. An orphaned lock file alone cannot prove ownership.
The writer checks both the lock and the grant before and after private
writes. [Same-cache recovery](../../crates/durability/src/selection/remote/cache.rs)
requires the same owner and epoch, a proven remote ancestor and an exact
overlap at the remote tip. It replays only the unpublished selected suffix.
After expiry, [writer takeover](../../crates/durability/src/selection/remote/cache/resume.rs)
stages the uncovered suffix and conditionally selects it with the fresh
reservation. A fresh cache requires an empty directory and recovers shared
history only. Both paths check every prepared output against its provider
generation and digest before publishing the new grant. A failed claim
can leave a partial local namespace. Preserve it for inspection.

The [control owner](../../crates/durability/src/selection/remote/owner.rs)
orders renewal, reservation, WAL publication and catalog changes. Flush
and compaction workers upload verified V12 candidates. The owner rechecks
their inputs against the selected catalog before preparing and committing
an edit. The runtime installs readers pinned to the confirmed generations.
Earlier snapshots keep their original sources and read sequence.

[WAL recovery](../../crates/durability/src/selection/recovery.rs) can
materialize local, shared or same-cache rows into the engine's memtable
type. It charges each mutation to the supplied budget and discards all
staged tables on failure. Expiry remains a read-time decision. The
highest replayed commit describes the recovered rows. A new writer
must still skip all IDs reserved by its predecessor.

The [journal group adapter](../../crates/durability/src/selection/local/journal/group.rs)
accepts the engine's prepared transactions. A strict barrier can cover
earlier buffered groups and select an exact offset even when later bytes
reach storage. Append IDs and sync generations are independent. The
[journal worker](../../crates/durability/src/selection/local/journal/worker.rs)
owns the active log and handles the WAL actor's sequenced submissions.
The actor validates the selected epoch, segment, offset and sequence
before advancing its frontier. It uses the journal's reservation for
allocation and refills the local limit without selecting buffered bytes.
The private cache needs a separate remote grant to extend its range.
The WAL actor accepts the recovered local worker once, after checking its
filesystem, prefix and epoch. It rejects a missing worker in a selected
state. The first strict barrier after takeover starts above the previous
reservation even when this process has never synced. The local coordinator
starts selected barriers at one so a first strict transaction needs no
prior backup or periodic sync. Actor tests commit
on either side of a rotation, exhaust the first reservation and recover
both groups after power loss.
Resident writes and spilled transactions use the selected journal. The
[spill handoff](../../crates/durability/src/wal/spill.rs) bounds the
resident rows and requires explicit completion. A disconnected source
fences the worker and releases queued requests. A strict barrier selects
earlier buffered rows across an unlogged sequence gap.
The worker serializes local catalog edits with WAL operations. A table
publication may follow intervening WAL barriers if the same catalog and
retirement anchor still apply. It rechecks coverage against the new prefix.
The [local runtime](../../crates/midge/src/runtime/state/selected_startup.rs)
installs verified, pinned read views for all live families. Family changes
and [flushes](../../crates/midge/src/runtime/event_loop/flush_pipeline/selected.rs)
publish through that worker. A committed output has to be readable before
the frozen table can retire. A failed readback keeps the old snapshot and
fences further publication until restart. Public engine startup uses the
selected writer, and the qualification gates below cover compaction,
cloud scheduling and write acknowledgements.

The [cloud publication path](../../crates/durability/src/selection/remote/publication.rs)
checks both the shared WAL and the unpublished cache suffix before
preparing a flush. The cache excludes new writes at or below the proposed
family cut while the control update is in flight. A failed preparation
releases that cut. A local GCS XML
test reads the surviving table after compaction, WAL retirement and writer
replacement. A separate test stages a transaction before a conflicting flush
and delivers it late. Publication checks the first transaction per family
against both pending and installed cuts. No path here deletes retired objects.

The [V12 reader](../../crates/table/src/sst/v12/reader.rs) and
[publication checks](../../crates/durability/src/selection/table.rs) verify
the full file before selection. Local reopen checks the selected digest.
Cloud reopen requires an immutable version on HEAD and on every range.
Local HTTP fixtures exercise GCS XML generations, [S3 version IDs](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
and [Azure blob versions](https://learn.microsoft.com/en-us/azure/storage/blobs/versioning-overview).
S3 and Azure reads send `If-Match` and check the returned version separately.
Missing version IDs, the replaceable S3 null version and opaque ETags alone
cannot qualify for V12. Verify backend support in deployment qualification.
The low-level `StorageObjectMetadata::generation` field now carries an
`ObjectGeneration` enum so callers cannot send an S3 or Azure version as
a GCS precondition.

The [local table factory](../../crates/durability/src/selection/local/tables.rs)
opens selected V12 inputs for the engine merge executor and streams the
outputs through the same encoder used by the buffered builder. The
[compaction tests](../../crates/midge/src/compaction/v12_tests.rs) cover
reopen, expiry, range deletion, input damage and memory pressure. A
crash test materializes a transaction, flushes the resulting memtable,
retires its WAL and reopens both historical values and the range deletion
from the selected table.

The shared row codec in `cntryl-midge-table` now exposes
`sst::encoding::encode_entry` and `sst::encoding::decode`. These replace
`encode_v5` and `decode_with_format`. Validate the table format at file
admission before decoding its rows. Passing a version to the row decoder
no longer selects or rejects a file.

Release qualification still requires the hard-break rehearsal and evidence
for the full [merge and release gates](#merge-and-release-evidence), including
matched performance runs and live-provider recovery.

## Design decisions

| Earlier proposal | Failure or cost | Revised decision |
|---|---|---|
| Append a complete root record per group and discard an incomplete tail | Truncating the last acknowledged record looks like an interrupted append. Recovery could silently roll back a success. | Atomically replace one bounded local selector. Keep the appendable WAL. |
| Unify the WAL catalog and metadata pointer | [Cloud DDL](../../crates/midge/src/runtime/ddl.rs) can still commit a family drop independently. A successor could see a different family catalog from the selected WAL. | Publish family changes, WAL membership and metadata through the same selector. Put remote ownership on that same conditional object. |
| Rebase staged edits without explicit preconditions | A compaction can consume replaced inputs or resurrect a dropped family. | Validate the exact input identities and family incarnation against the current selection. Recompute stale work. |
| Carry forward all three durable compaction phases | Separate manifest publication and intent clearing require another selection and another ambiguous outcome. | With the new root, select outputs, retire inputs and complete the intent in one edit. Reclaim later. |
| Prove a 50% decoding reduction against tuned V5 | Both layouts can use 32 KiB pages. Changing page size confounds the routing comparison. | Compare routing at equal geometry. Measure the 50% data-page target separately against the original 64 KiB control. |

The [metadata boundary analysis](metadata-durability-boundary-1093.md) explains the
torn-tail ambiguity. Reuse its immutable objects, checked references and bounded
staging. The tradeoff for a single local selector is an extra file replacement
and directory sync per durable group. Measure that cost before release.
Remove the optional [amortized sync floor](wal-sync-accounting.md). Its gap
between a successful sync and a recorded boundary conflicts with proving
every acknowledged byte after damage.

## Authority and ownership

One selection names a complete recoverable state. A root carries database UUID,
format, writer epoch and owner, generation, predecessor digest, publication ID,
reserved sequence and segment limits, manifest and intent references, and the
WAL chain tip and retirement anchor. A local root also selects the active
segment ID, exact byte end and prefix digest. Use inclusive maxima and
exclusive byte ends consistently. Bind references to kind, identity, length
and digest. Bind remote reads and deletes to the exact provider version.

Keep the selector within 64 KiB. Reference immutable, bounded pages for growing
history. Stream WAL membership between anchor and tip. Keep the existing
16-object and 64 MiB control-metadata limits, admission before allocation and
checkpoint before overflow. Do not copy the manifest or enumerate every live
WAL segment on a commit. Listings may establish emptiness or find garbage.
Only the selected root establishes membership.

The local root owns local-mode history. In cloud mode the remote root owns
shared history. The private cache root can additionally prove a local suffix.
It cannot select remote files, reverse a family drop or authorize remote GC.
The FORMAT marker and namespace ownership records identify the store but
cannot select a generation.

| Owner | Responsibility |
|---|---|
| `crates/durability` | One typed selection model, codecs, validation and legal transitions. Reuse the chain, reservation, frontier and retirement invariants. |
| `crates/core` and `crates/storage` | Filesystem staging, conditional provider operations, immutable identity and version-pinned reads. Return evidence and distinguish rejected from uncertain effects. |
| `crates/table` | One V12 writer pipeline and one checked reader shared by queries, verification, inspection and compaction. |
| `crates/midge` | Admission, dependency ordering, publication, acknowledgements, recovery and reclamation. Workers report evidence. Only the coordinator can advance a selected generation. |

### Local commit

1. Reserve IDs durably before allocation. Sync newly created segment names and
   all referenced bytes before publishing a reference. Group WAL syncs and
   maintain the active prefix digest incrementally. Keep the existing selected
   prefix readable during rotation, including a crash after sealing but before
   selecting the successor.
2. Under the writer-effect fence, verify the predecessor and publish `ROOT`
   with [staged replacement](../../crates/core/src/io/staging.rs). Sync the
   staged file, rename atomically, then sync the parent directory. A visible
   rename alone cannot prove power-loss durability. On uncertain directory
   sync, fence, preserve both sets of referenced files and withhold success.
3. Advance the local proof and release covered callers only after the barrier
   completes. A crash during publication may expose either complete selection.
   A lost reply after the final sync must recover the new selection.
   A missing, truncated or invalid selected root fails closed. Ignore staged
   roots and bytes beyond the selected WAL end. Never scan for an older winner.

### Cloud publication

Use the existing `midge_primary_lease.json` key with a new, incompatible bounded
envelope. It holds ownership, expiry, a monotonically changing control revision,
a unique attempt ID, an optional handoff target and the selected root reference.
Never delete it on release. Renewals change
the revision without inventing a new data generation. Claim, renew, transfer,
release and publish all compare against its exact provider version.

- Upload immutable bodies concurrently under unique names and bounded durable
  reservations. Verify them before proposing selection. Reserve capacity for
  renewal and recovery. Keep body I/O outside the serialized control update.
- Select only sealed remote WAL segments in chain order. A flush publishes
  its SST identities and frozen family frontier together. A family creation
  or drop changes the catalog, family frontier and next-ID floor in one edit.
  A dropped ID stays retired even if the name is reused. Never publish a
  dependent write before its family exists remotely.
- One off-loop coordinator prioritizes renewal, validates owner, epoch,
  predecessor and dependencies, then issues the conditional update. A successor
  must win that same comparison and validate the resulting history before
  serving. A delayed predecessor can write an orphan but cannot select it.
- After a lost response, read back the exact publication identity. Seeing the
  predecessor still selected leaves the request unresolved. Retry only the
  identical conditional mutation against the original version or fence.
  A different successor does not prove whether the prior operation committed.
  Persist enough evidence to reconcile after restart. Retain candidates
  and block dependent deletion until resolved. Fence on
  uncertain authority or lease expiry, even with outstanding requests.
- Reserve ranges in the remote root before handing out cloud sequences.
  Unused reservations may leave gaps. Prove continuity by WAL links and
  complete transactions. A sequence high-water mark alone proves no write.
  During an outage, apply backpressure before exhausting reservations, the
  lease, memory or disk limits.
- Retire only a contiguous prefix whose per-family maxima are covered by the
  selected manifest, including durable drop markers. Preserve the anchor.
  Wait for readers, backups, unpublished work and unresolved uploads before
  deleting the verified version. Prefer retaining an object to guessing.

### Acknowledgements and restart

| Write option | Required before success for a transaction with writes |
|---|---|
| `sync()` | Local visibility and a durable local selection covering the group. |
| `buffered()` | Local visibility and WAL append. A later completed barrier can make it durable. |
| `cloud_async()` | Local visibility and a durable local selection in the same cache. No wait for upload of this group. |
| `cloud_strict()` | Local visibility and proven selection of a covering remote WAL prefix or published SST state. An upload receipt alone is insufficient. |
| `best_effort()` | Visibility without WAL. Durability requires a selected flush covering that family in the relevant store. |

Keep the [transaction mode checks](../../crates/midge/src/engine/api/transaction.rs).
Memory mode has no restart guarantee. Read-only commits validate options, release
their snapshot and return immediately. Empty read-write `sync()` is a barrier.
Other empty commits allocate nothing. Assertion-only commits revalidate at
serialization without writing a transaction record. Preserve local sync and
strict cloud barriers, including `Busy` for uncovered unlogged writes in the
asserted family. Track unlogged ranges separately for `wait_cloud_durable`.
After possible application or selection, return `OutcomeUnknown` on uncertainty.
Reserve definite rejection for a transaction proven unable to appear.

Test the public return boundary through both resident and spilled commits.
Hold the root sync while WAL sync completes, then hold remote selection while
uploads complete. In each case assert exactly which callers can return and
that an unrelated read can progress. Replace the [immediate apply acknowledgement](../../crates/midge/src/runtime/event_loop/durability_sync.rs)
for async writes with a waiter for the covering local group. Keep queued
callers eligible to share the barrier.

Record cache identity, last proven remote ancestor, owner and the exact local
suffix. On same-cache restart, reconcile a possibly successful remote publication
before replay. Prove overlap by segment and transaction identity, then recover
each unpublished commit once. A newer unrelated owner, wrong UUID or divergent
chain forbids replay. Leave the cache intact and report the conflict. A fresh
cache uses remote selection only. Unplanned takeover or cache loss can lose
unpublished async writes. Planned handoff must drain logged writes, publish
unlogged family flushes and transfer the exact final selection before success.

## One PR, ten ordered red → green checks

For each step, capture passing behavior first, then reproduce the missing
invariant through a production path. Commit the failing test followed by the
smallest implementation and removal of the superseded path. Record the failing
assertion, focused green command and evidence in the PR. If a test already
passes, keep it as characterization and identify the uncovered case. No
manufactured failures, ignored regressions or source-text assertions.

### 1. Deterministic replay

**Red.** In [WAL campaigns](../../crates/midge/tests/wal_campaigns.rs), hold
two compactions, a flush and a provider reply around a commit. Force lease
loss before releasing the reply. Replay with reversed worker arrival order
and assert that the scheduled winner and recovered history stay identical.

**Green.** Use existing worker gates, clocks and provider fixtures. Save the
release order and outcomes with the crash image. Four replays must agree on
ordered publication events, frontiers and recovered rows. Change one release
to prove the schedule actually controls the race. Keep real-thread stress.

### 2. Compaction ownership

**Red.** In the [publication retry path](../../crates/midge/src/runtime/event_loop/compaction/phase_retry.rs),
deliver an earlier completion after the same token and phase have been
resubmitted. Exercise shutdown and lease loss at each durable boundary.

**Green.** One event-loop owner matches token, phase, attempt and epoch.
Stale evidence changes no slot, reservation, input or frontier. Settle once.
Carry this test through the atomic manifest and intent edit in step 5.

### 3. Caller-owned receipts

**Red.** Lose the reply before and after strict selection. Race two retries
and reopen after compaction for resident and spilled transactions. Include
reuse of an operation ID with different input.

**Green.** In the transaction guide and integration tests, reserve a key prefix
outside business deletes and TTL. Use `insert` without expiry in the same
family and transaction as the mutation. Store a request fingerprint and
result. On uncertainty or insert conflict, use a fresh read-write transaction.
For a match, confirm with `assert_value` and the appropriate strict barrier.
For absence, repeat the guarded transaction. Reject mismatches. Require one
mutation and one receipt through the retry window. No engine receipt API or
promise about external side effects.

### 4. Sustained compaction

**Red.** Hold publication under a bounded pool while L0 grows. Release it with
queued writes and verify progress without a manual compaction or restart.

**Green.** Check bounded admission, resumed writes, debt below the trigger
after drain and released reservations with existing scheduler fixtures.
Extend `tier4_system_compaction_backpressure` to record offered and admitted
rate, debt over time, stalls, peak memory, commit p99 and drain time. A
throttled writer alone cannot demonstrate sustainable throughput.

### 5. Replace persistence and remove the old paths

Land each row as a red → green pair. Build codecs and recovery against
fixtures first. Switch production readers, writers and startup together once
the complete path works. No intermediate commit may publish a partial FORMAT 12.

| Order | Red case | Green condition |
|---|---|---|
| 5a. Admission | Old, future, malformed, unmarked or mixed local and cloud stores, injected filesystems, wrong cache, old backup and interrupted creation | Probe before [path creation, cache reservation and lease acquisition](../../crates/midge/src/engine/startup/assembly.rs). Assert zero writes, deletes, repairs and lease changes on incompatible input. Check every distinct control, WAL and SST namespace. Missing authority with residue fails closed. |
| 5b. Bootstrap | Two creators race, including distinct control stores sharing a data prefix. Crash after every initialization effect. | Bind every distinct namespace to one database UUID and role set with exclusive creation. Recheck under the claim. Publish the initial empty selection last. Recognize only a proven matching initialization attempt. Otherwise preserve residue and refuse. Never silently recreate a missing root. |
| 5c. Wire contract | Unknown version or kind, duplicate fields, oversized lengths, bad checksums, wrong database, wrong object, missing predecessor | One canonical encoding per kind. Bound extents and allocation before decode. Cover local and remote roots, leases, handoff, manifest, intent, WAL, backups and persistent auxiliary records. Freeze independently checked golden bytes and rejection cases. |
| 5d. WAL | Tear each boundary, truncate acknowledged bytes, reorder or duplicate spill chunks, cross family IDs, rotate during a transaction or crash after reservation | Replace TLV with typed checksummed records, fixed family and sequence fields, explicit flags and canonical lengths. One resident batch or ordered bounded chunks with a final count and digest. Preserve linked headers and sealed family maxima. Replay complete selected transactions once. Never reuse an allocated ID. |
| 5e. SST | Range-only table, deep history, duplicate sequence across leaves, TTL boundary, oversized entry, corrupt frame, wrong table, interrupted publication | Use the [V12 layout](sst-v12-design.md) in the shared streaming and buffered pipeline. Bind table UUID, family, format, length and digest through intent, manifest and reader cache. Match the MVCC model for reads, forward and reverse scans, compaction and reopen. |
| 5f. Local selection | Fail WAL sync, selector write, file sync, rename and parent sync separately. Truncate a previously acknowledged selector. | Old or new complete selection before success, exact selected history after success, corruption on damaged selection. Group waiters require the right barrier generation. |
| 5g. Cloud selection | Delay a stale CAS across takeover, lose a reply, publish WAL out of order, race drop and recreate against compaction, stop uploads during async writes | One fenced selection, no stale resurrection, no acknowledgement over a gap, exact same-cache recovery and fresh-cache recovery of every strict success. Test both sides of planned handoff and renewal starvation. |
| 5h. Cutover | Open, verify, prepare replacement, back up or restore across a format boundary. Attempt cleanup while a candidate can still win. | All entry points enforce the same compatibility and authority rules. Only FORMAT 12 is emitted or admitted. Preserve all reachable and uncertain objects. Complete the deletion table below. |

### 6. Bounded reader memory

**Red.** Disperse reads across leaves with a scan holding pins under a small
shared budget. Force eviction and a case with no evictable memory.

**Green.** Charge stored bytes, decoded allocations, temporary buffers and
pins through `ReadMemory`. Evict idle entries by immutable identity. Return
identical results after eviction or typed pressure when nothing fits. Release
charges on close, cancellation and errors.

### 7. Remote request bounds

**Red.** Count actual provider calls with the block cache enabled and disabled.
Replace a remote object between the tail and page reads.

**Green.** Reuse a charged 64 KiB tail and pin every range to one version.
After identity acquisition, an ordinary point-only negative Bloom lookup costs
one range on a small table and at most two on a large table. Allow one more
data page for a hit or false positive. Fail on version change. Report HEADs,
startup verification, overlapping deletes, deep directories and exceptional
keys separately.

### 8. Fail-closed open and read-only salvage

**Red.** Corrupt a selected WAL frame, root, metadata reference, point page
or range tombstone. Ensure an older value hidden by a lost deletion cannot
be returned as a verified live row.

**Green.** Validate selected history before serving. Verify SSTs fully at
publication. Stream-check local SSTs against their recorded digests. On cloud
open, match the exact immutable version that was verified at publication.
Fail closed if the provider cannot establish that identity. A filename,
size or opaque ETag alone cannot attest to content. Preserve the
[bounded cloud startup contract](ephemeral-cloud-storage.md) with a test
that counts bytes and forbids downloading the SST inventory. Damage hidden
behind an unchanged provider identity can only be detected when the affected
bytes are read. Verify every fetched frame and fail the read on any mismatch.
Never fall back to an earlier generation.

Expose properties, block statistics, index entries and bounded reads through
the V12 reader. Separate salvage from engine open. Export verified raw records
with source identity, sequence, kind, omitted extents and uncertainty about
visibility. Exclude incomplete transactions. Do not present fragments as a
consistent snapshot. Inspection and salvage have no writer authority or
repair path. Preserve the scope, schema and exit codes of
[`midge verify --json`](../user-guides/verification.md).

### 9. Hard-break rehearsal

**Red.** Attempt old backup restore, restore into a populated destination,
or use a damaged or partial inventory. Exercise both binary directions on
disposable copies. Older binaries can acquire a lease before reading FORMAT.

**Green.** Verify a single selected backup cut and stage restore to a separate
empty destination on supported backends. Check rows, family catalog and
frontiers after reopen. Rehearse fresh-cache cloud recovery separately.
Prove old binaries cannot serve or publish into the new store. Isolate paths
and credentials during cutover. To roll back, stop new writes, preserve both
stores and reconcile post-cutover writes before routing to the old deployment.
No implicit import or automatic rollback.

### 10. Production performance evidence

**Red.** Extend the layout fixture with a covering range deletion, an expired
winner and enough dispersed probes to exceed the metadata budget. Require
correct results after eviction and reopen. The [historical trial](sst-v12-design.md#measured-point-layout)
repacked point pages and retained visited leaves. Its timings cannot qualify
the V12 writer, range index, memory policy or durability changes.

**Green for code.** Exercise production V12 through `tier1_hotpath_sst_layout`
and `tier2_subsystem_sst_layout`. Assert real writer output, known probe
answers, decoded bytes, request counts and budget release in Rust tests.
Compile the affected benches. Performance remains pending until measured.

## Deletion checklist

Delete the superseded implementation and its callers in the same change that
makes its replacement usable. Port each relevant negative test first. Keep
historical bytes only as read-only refusal fixtures. Use the pinned old source
revision for measurements and old-binary rehearsal.

| Remove from the implementation | Keep or replace with |
|---|---|
| `Engine::upgrade_format_9`, startup `format_upgrade*` and `cloud_format_upgrade*`, migration gates, source digests, upgrade-only reservation and cleanup paths | Exact FORMAT 12 admission and typed incompatibility errors |
| FORMAT 9 snapshot and journal selection, mutable intent suffix repair, JSON mirrors, FORMAT 10 dispatch and separate `metadata/HEAD` selector | One immutable metadata representation selected by the root. Retain checked extents, predecessor validation, bounded staging and pin accounting. |
| Independent `wal/LEDGER` persistence, mirrored publication catalog, epoch discovery from competing authorities, TLV and legacy filename fallbacks | One root-selected WAL history, durable reservations, linked segments, streaming recovery and safe retirement |
| Legacy lease parsers, separate committed pointer, DDL registry and `ddl.prepare.json` reconciliation, legacy handoff prefetch | One fenced control update. Retain exclusive locks, expiry, read fencing, planned transfer and protection against stale effects. |
| `AmortizedSyncFloor`, its builder setting, timer and deferred proof branches | Exact proofs per durable group. Keep group commit and separate WAL, root-file and directory sync accounting. |
| V5 footer, flat sparse index, table-wide filter loading, trie routing, experimental point repacker and duplicate decoders | V12 partitions, existing row semantics, restarts, compression, Bloom primitives and range handling. Retarget existing fuzz and bench entry points. |
| Writable `RecoveryPolicy::Salvage`, policy setters, degraded startup, `RemoteSstFs` salvage overrides and old backup decoders | Strict open, explicit read-only salvage, verified FORMAT 12 backup and restore |
| Stale cache and spill identities, old residue names and upgrade staging sweepers | Bind cache entries to database, table and object version. Use fresh spill identities. Clean only proven disposable files after admission. |
| Mixed-format test builders, upgrade-success expectations, compatibility-only options and stale instructions | Minimal refusal fixtures, new golden bytes, preserved corruption and crash regressions, updated API docs and release notes |

Treat the API removals as breaking changes. Remove obsolete exports, feature
branches, metrics and dependencies once their last real caller is gone.
Do not remove conservative retention, provider preconditions, bounded admission
or a supported backend just because a path is labeled legacy. Keep the
workflow-facing `tier1_hotpath_trie`, `tier4_system_sst_v5` and
`sst_v5_in_memory_point_lookups` identifiers where required. Identify the
actual V12 operation and format in the result and never pool unlike workloads.
No compatibility implementation is needed to retain a command name.

## Merge and release evidence

For the implementation PR, run focused Cargo tests during each pair, then
run the following checks after code completion.

```sh
cargo fmt --all --check
cargo build --locked -j 2 --workspace
cargo clippy --locked -j 2 --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic
cntryl-tools validate-tests
cargo test --locked -j 2 --workspace --features failpoints --no-fail-fast
cargo test --locked -j 2 -p cntryl-midge --test fault_injection --features failpoints -- --test-threads=1
cargo bench --locked -j 2 --workspace --all-features --no-run
```

**Merge requires** all ten code checks, a reviewed deletion checklist, green
existing CI, zero model differences, zero lost acknowledged strict writes,
zero same-cache async losses within contract, no stale publication or unsafe
reclamation and no mutation on incompatible admission. Record which tests
were ported for each removed path. Update the format specification, write
contract, operator runbook and release notes with the code.

**Release requires separate evidence on an idle host.** Use the
[baseline procedure](baseline-procedure.md) for absolute reports at each
revision. Add a matched design comparison with three independent pairs per
workload, alternating order, identical fixtures, compression, budgets, host
and provider settings. Fix the rows, offered rates and timing windows before
running. Retain raw reports, median p50, p99 range and variance diagnostics.
Apply the existing tier limits within each revision. An unstable or inconsistent
row stays inconclusive and cannot clear a required gate.

- Compare V12 routing against tuned V5 at the same page size. Require higher
  first-hit and mixed-probe throughput in all three accepted pairs. Require
  at least 50% fewer ordinary cold-hit decoded data-page bytes against 64 KiB
  V5. Report metadata, total bytes and object requests alongside that result.
- Require no more than 5% regression in comparable scan and flush throughput
  or p99 latency. Report compaction debt at a fixed offered rate, post-ingest
  drain, recovery time, peak memory and local sync group costs. Require bounded
  debt, zero hard stalls at the declared sustainable rate and recovery below
  the configured trigger after ingest stops.
- Compare cloud acknowledgement costs by guarantee. Report the stronger
  async barrier separately from the old visibility-only timing. Include
  provider failures, fresh-cache recovery, old-binary refusal and rollback
  rehearsal in qualification. A failed gate blocks release. Optimize or
  revise the design before release without adding a legacy fallback.
