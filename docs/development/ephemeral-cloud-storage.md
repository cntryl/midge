# Ephemeral local storage for cloud persistence

Cloud-backed Midge must be able to operate a terabyte-scale object-store
dataset using a small, explicitly bounded local working disk. A 20 GiB local
budget must not imply a 20 GiB database-size limit. Local space is for active
WAL, transaction spill, and flush/compaction staging; published SST data lives
in object storage. This is an architectural requirement, not evidence of a
completed terabyte-scale provider qualification.

Midge serves the single-node reader/writer workloads of Fitz and Cassie. Cloud
persistence does not imply separate reader replicas or an independently
coordinated compactor. Lease checks still protect against an old owner or
delayed publication after takeover.

## Startup and reads

Startup loads the manifest and recovery metadata and checks remote SST
existence and size without downloading the manifest's SST inventory. Catalog
memory and the number of metadata requests remain proportional to SST count.
Bloom filters, indexes, and data blocks are loaded when an SST is actually
opened for a read or maintenance operation.

SST V4 already separates checksummed footer, metadata, index, bloom, trie,
tombstone, and data blocks. A remote immutable filesystem view uses conditional
range reads to access these existing blocks. One reader pins one provider
object identity, including across its repeated file opens. A provider must
return the requested range, length, and identity; a whole-object response is
rejected and its response buffering is capped. Arbitrary local SST files are
not trusted as a cache of that identity.

One quarter of the configured shared block-cache allowance is the share for
reader metadata. The remaining allowance holds data blocks. Idle readers are
evicted under pressure; active readers keep their reservations until released.
A read whose index or range tombstones exceed the share uses the rest of the
allowance and then idle foreground memory, always charged; such a reader is
closed after the read. It fails with a resource error only when the bytes fit
nowhere. Filters, tries and the range-tombstone lookup index only save time, so
a reader without room for them opens without them and checks the data itself.
Range tombstones are never left out. A scan cannot leave every previously
visited SST reader resident.

New files stay small beside that share. Compaction starts another output, and
an active memtable becomes due for a flush, when the metadata that a reader
would load reaches about a quarter of the share.

Reader admission deduplicates simultaneous opens of the same immutable SST.
Independent SSTs can open concurrently within a small metadata-budget-derived
owner limit. Provider I/O runs outside the coordination lock. Failed opens
release ownership, wake their waiters with the same failure, and allow retry;
an unwinding owner also releases its waiters. No additional reader process or
background task queue is involved.

## Working disk and compaction

Cloud mode exposes `OpenOptionsBuilder::local_storage_budget(bytes)`. WAL
append, transaction spill, flush, and compaction staging use shared admission
accounting. Failed or ambiguous writes retain their charge; confirmed removal
of a local file releases its resident charge. Published SSTs are evicted after
remote publication instead of accumulating a second database copy locally.
Flush admission covers a conservative encoded output bound and its simultaneous
cloud-readback verification file before writing either. A failed publisher
keeps its reservation across retries. Failed cleanup retains capacity charges,
and startup accounts for any recovery scratch that could not be removed.

When the local budget is at least 32 MiB, a quarter of it is set aside for a
disk cache of remote SST ranges before WAL, spill, flush and staging admission
see the budget, so the cache can never consume space they need and needs no
eviction under their pressure; within its share it evicts least recently used
ranges. Smaller budgets are entirely working space and get no cache. Entries are
keyed by the object's pinned identity and byte range and record that identity
and a CRC32C; an entry that fails either check or is missing falls through to
the provider. A read of up to 1 MiB that no single entry holds is joined from
adjoining or overlapping entries of the same identity, each checked the same
way; if any part is missing or fails, the whole range is downloaded in one
request. The directory is
disposable and cleared on open. A reader open fetches the object's tail in
one range read so the metadata blocks behind the footer come from the cache.

Before WAL append, cloud transaction admission checks the complete operation
set against a flush window of half the local disk budget, including both the
encoded SST bound and its verification copy. Active generations are frozen
before combining them with another transaction would exceed that window;
automatic flush also starts when their charge reaches one quarter of the disk
budget. An atomic transaction which cannot fit by itself returns `NoSpace`
before WAL append. These conservative limits apply to values, point deletes,
range tombstones, and spilled transactions; increasing the memory budget does
not increase this disk allowance.

Admission also reserves reusable flush capacity in the shared disk ledger.
WAL, spill, and compaction cannot consume the last space needed to publish an
accepted memtable. Pressure across many small column families starts flushes
even when no individual family reaches its usual threshold.

A commit that fits once running work returns its space is refused with the
retryable `WriteStall` before WAL append, and `wait_for_write_stall_clear`
waits for that work: retirable WAL, a flush, or a compaction. It gets `NoSpace`
when it would not fit even then. Staging whose removal could not be proven
stays charged until the next startup, so no commit waits for it.

The existing runtime metrics expose a nested `local_storage` snapshot. It
separates resident WAL, transaction spill, SST cache, startup residue, active
flush staging, reusable flush headroom, compaction staging, and WAL reservations.
The oldest admission class that has failed without subsequently succeeding
includes its reason, requested bytes, free bytes at rejection, age, and attempt
count. This is bounded diagnostic history, not a count of waiting callers.

In ephemeral cloud mode, ready flush, compaction, and WAL retirement workers
take turns at existing publication boundaries. A task waiting for its retry
time does not hold a turn. WAL retirement runs without other maintenance
workers. While compaction computes, a due immutable flush may
use its separately admitted memory and reserved disk headroom so accepted
memtables can publish and release memory. Manifest publication remains
serialized; an active publication or verification barrier still blocks a new
flush. Another compaction and WAL retirement wait for the compute owner.
Immutable memtables retain their earliest known WAL segment until publication;
unknown provenance conservatively prevents floor advancement.

Explicit `compact_all` requests and their continuations use those same turns.
Only a pending manual request forces compaction below ordinary background
thresholds. Local and non-ephemeral modes retain worker overlap
and direct manual continuation, with automatic work using background policy.

WAL retirement uses the verified summaries in the authorized catalog and the
per-family frontiers in a committed shared metadata generation. It selects
only a covered prefix and revalidates the generation and writer authority
before the catalog CAS. Provider identity probes supply conditional delete
targets; they do not prove data coverage. Failure, uncertain authority or an
expired attempt retains the unretired prefix for a later attempt.

Compaction streams remote inputs and drains each completed output partition to
object storage before producing the next. Its staging reservation covers the
scratch and finalized partition. An indivisible output which cannot fit is
rejected. Input files remain authoritative until the complete replacement set
is published. An interrupted prepublication upload may leave an unreachable
remote object; it never authorizes deletion of an input. The existing per-CF
SST filename allocation counter is durably advanced and mirrored before the
worker starts, preventing a replacement process from reusing an orphan name.

Inner-level compaction prefers input work covering at most four effective
output partitions. Cloud planning uses the smallest partition allowance from
the configured SST target, compaction memory, immutable publication workspace,
and ephemeral staging window. An oversized source batch is reduced before
recomputing its complete target overlap. If one source still spans too much
target data, proven interior target boundaries permit a source-only same-level
split that retains raw versions, expiration and tombstones. The subsequent
merge still includes every target overlap. Indivisible or unproven layouts
keep their conservative complete closure, so this is a work target rather than
a hard latency bound.

Cloud WAL recovery reads catalog-authorized objects through bounded ranges;
it does not copy the backlog to local disk. Even one WAL object may exceed the
local budget. The catalog's size and complete-file checksum are verified by
streaming before replay can publish a checkpoint. Local aliases are compared
in chunks and renamed into place without making another copy.

Replay uses configured memory allocations and available local disk to bound
frame decoding, open transactions, and recovered memtables. Before the next
atomic operation would exceed the working set, startup publishes recovered
data through the normal lease-checked SST and manifest protocol, then releases
that memory and evicts the published local SST. An indivisible transaction
still needs enough working capacity; total cloud backlog has no corresponding
size cap. Existing local residue continues to count against local capacity.

Recovery checkpoints do not themselves retire source WAL. They publish SSTs
and advance the relevant family's flush frontier in the durable manifest.
After an interrupted startup, replay uses the authorized chain and those
frontiers to admit complete transaction units; it does not probe SST contents
to infer which individual values or deletes are covered. A missing required
family frontier fails closed. Input validation and epoch discovery require
multiple streaming passes; recovery
time and object-store traffic therefore grow with the backlog. Catalog and
source identity metadata grow with the number of objects, not their contents.

## Integrity and recovery

Metadata-only startup cannot promise a full database scrub. Data-block
corruption is reported when that block is read; it must never become a
successful missing-key result. The footer and every fetched SST block retain
their existing CRC checks. Conditional reads prevent mixing object versions
within a reader.

Unfinished publication intents require stronger validation: verify their exact
file size and recorded complete-file checksum through bounded range reads.
This work may read all bytes of the relevant outputs, but must not stage all
outputs locally. When migrating an existing local cache, verify the remote
publication proof before discarding a resident copy. An empty local cache does
not trigger that migration scan.
Explicit salvage recovery can retain an individually verified local SST when
its remote copy is unavailable. Only those named, verified copies bypass remote
reads, and they continue to count against the local budget.

WAL retirement is prefix-only. A verified catalog entry records per-family
maximum sequences; every live family must be flushed through its maximum in
the committed shared generation, or have a durable dropped-family frontier.
The catalog retirement records that generation in `retired_by` before physical
deletion is scheduled. It does not rescan WAL records or use exact key probes
and SST checksums to infer coverage. Object identity still matters for
conditional deletion, and publication/recovery retain their own checksum
validation. Local retirement similarly advances durable `log_start` before
removing files. See [the WAL authority design](wal-redesign-808.md).

A process-local cleanup queue can lose physical delete work on crash while
the catalog still durably excludes the retired prefix. PR #983 implements
#943's bounded anchor-based WAL rediscovery and protected SST orphan discovery.
Focused request-budget and protection tests cover those candidates; #943 remains
open for its sweep-enabled crash campaign and complete snapshot/reclaim evidence.
Any general SST orphan sweep must additionally protect live snapshot sources,
compaction inputs, publication intents and admitted work. An age window and
absence from the current manifest do not authorize deleting a pinned SST.

The state transitions that permit release or deletion are:

| Transition | Required proof |
| --- | --- |
| WAL admission to failed append | Release only when no write was queued or rollback was durably completed. |
| Local WAL to cloud authority | Immutable object publication and the lease-fenced WAL catalog both succeed. |
| Recovered memory to SST | SST upload, publication intent, manifest update, and control metadata publication complete before memory is released. |
| SST publication to cache eviction | The remote object is durable and the manifest makes it authoritative. |
| Compaction inputs to obsolete files | The complete replacement set is published before any authoritative input is deleted. |
| Failed staging to available disk | Every possible output and scratch file is absent or remains explicitly charged. |
| Cloud WAL to retired objects | The committed shared family's frontiers cover a catalog prefix; generation and writer authority are revalidated, the catalog records retirement, then identity-conditional deletes run. |

No global replay sequence alone proves that another column family's records
were checkpointed. Recovery keeps whole transaction units and uses that
family's persisted frontier to decide replay eligibility. SST contents do not
independently authorize WAL replay suppression or retirement.

## Qualification

Use deterministic filesystem-backed cloud and counting/conditional provider
tests for range sizes, transferred bytes, corruption, version replacement,
cache loss, bounded metadata retention, and publication recovery. Measure peak
working disk during writes and compaction, including temporary files and
failed uploads. Final disk size alone is insufficient evidence of a bound.

The filesystem cloud simulator retains control metadata locally. Its cold
SST/WAL cache recovery tests preserve that metadata; they do not establish
recovery after losing the entire local disk. Native cloud startup restores
control metadata from object storage. The native S3 provider campaign against
Sqrzl separately exercises complete local disk loss, a crash after a durable
recovery checkpoint, and repeated fresh-process opens.

See [the operational cloud campaign](cloud-operational-qualification.md) for
configurable profiles, measured evidence, and the scope of each observation.
Runtime remote-range counters measure actual SST range calls, returned bytes,
failures, and elapsed time for reads and compaction. They exclude cache hits,
HEAD requests, WAL recovery/retirement, and control metadata requests; they
must not be interpreted as a total cloud API bill.

Live qualification must separately measure a cold-cache open, random reads,
scans, sustained writes/compaction, interrupted publication, and recovery on a
20 GiB working disk with a remote dataset substantially larger than that disk.
Record the provider, exact revision, peak disk and memory, request counts,
transferred bytes, and recovery time before making operational scale claims.
