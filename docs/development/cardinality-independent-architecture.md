# Cardinality-independent LSM architecture

Midge has no fixed supported key-count ceiling and no compaction fan-in limit
based on the number of non-overlapping target files crossed. The checked
contract is about retained work and memory as SST cardinality grows. Catalog
storage remains proportional to SST count, and elapsed I/O remains
proportional to the bytes and files that actually intersect an operation.

This is an architectural bound, not a promise that databases of different
sizes have identical wall-clock latency.

## Assumptions

The tight read bounds apply after every L1+ SST has complete key bounds and the
level satisfies the non-overlap invariant. Newly flushed and compacted SSTs set
`key_bounds_complete`. A file without complete bounds remains readable in a
conservative fallback bucket. Maintenance no longer re-summarizes such files
(#844), so one stays in the fallback until compaction rewrites it. A verified
overlap quarantines the level until automatic same-level repair publishes a
disjoint replacement. Reads stay conservative while repair runs.

The L0 bound assumes writes use the current admission path. A database opened
with historical state already above the ceiling remains readable, stalls new
writes, and schedules recovery compaction. Reaching the ceiling during live
operation also schedules pressure-recovery compaction, even with ordinary
background compaction disabled. Startup, flush publication, and periodic
maintenance use the same authority and ingest gates. Storage operations must continue to
succeed, and admitted write rate must stop or remain below compaction service
rate, for the progress guarantee to apply.

FORMAT 3, SST V4, the public API, compaction intents, and manifest edit schemas
are unchanged. The only manifest compatibility addition is the optional
`key_bounds_complete` metadata field; absence means untrusted.

## Checked work bounds

Let:

- `H = l0_compaction_trigger + max_immutable_memtables_per_cf + 1`;
- `L` be the configured number of levels, including L0;
- `n_i` be the number of complete-bound SSTs in lower level `i`;
- `R` be the number of contiguous L0 groups with strictly disjoint complete bounds;
- `r_j` be the number of files in complete L0 group `j`;
- `U` be the number of L0 files with uncertain bounds, each retained independently;
- `S` be the number of selected L0 source files in one compaction.

| Operation | Retained or opened SST work | Metadata selection work |
| --- | --- | --- |
| Snapshot capture | zero `FileMeta` clones; one `Arc<SstReadView>` clone | constant after a catalog publication |
| Point read | at most `H + 2 * (L - 1)` candidate readers | `O(H + sum(log n_i))`, plus returned candidates |
| Forward or reverse range scan | at most `R + U + (L - 1)` active SST cursors; `R + U <= H` under steady-state admission | `O(R + U + sum(log r_j) + sum(log n_i) + selected files)` |
| L0 compaction | at most `S + 1` merge heads | target span metadata is linear in overlap count |
| Inner-level compaction | at most two merge heads | target span metadata is linear in overlap count |
| L1+ overlap repair | at most the admitted fan-in of independent merge heads per raw pass | scratch bytes are admitted and every version survives until the final pass |

L0 files may overlap arbitrarily, so the read view checks their manifest bounds
in recency order. A point read opens only files whose complete, valid bounds
include the key, plus every file with incomplete, missing, or inverted bounds.
Both endpoints are inclusive so range-tombstone coverage remains conservative.
Candidates are visited newest-first, one L0 file or one deeper level at a time,
and the read stops at the first group that yields a point state or a covering
range tombstone; level order (SST-10) guarantees every older source holds only
older versions, so a key found in the memtable opens no SST (#903). L0 files
whose sequence ranges cannot be ordered are visited together.
Admission bounds steady-state L0 by `H`; historical or recovered backlogs can
exceed this count and remain readable. Selection then checks the actual L0
count without imposing a startup limit. Complete L1+ files are ordered by full
key coverage. Binary search finds a point or range boundary; equality at adjacent
boundaries may conservatively select both neighbors.

A range scan chains contiguous groups of complete, strictly disjoint L0 files
and uses one chained cursor for each lower level. The immutable view constructs
L0 groups in recency order, closing a group on overlapping, touching, or uncertain
bounds. It sorts only within each disjoint group, preserving equal-sequence value
precedence between sources in both directions. Unknown files remain independent.
Each complete run is trimmed to the requested range using binary search; unknown
files remain candidates regardless of advisory bounds. `R` counts these recency
groups, which may exceed the minimum number of overlapping runs obtainable by
reordering files.
The chained cursor opens one ordered file at a time. Tombstones from every source
are collected before emitting rows, including files containing only tombstones.

A fully disjoint recovered L0 inventory needs one active SST cursor even when
its reader metadata exceeds the cache pool. Overlapping groups and uncertain
files still require independent cursors; a sufficiently large overlap backlog
can reach the resource limit and require maintenance. This change adds no
startup inventory cap. Scan work still grows with the files and rows read.

Compaction represents source files and the complete target-level span
separately. L0 retains one head per bounded selected source plus one chained
target head. The L0 batch is selected in level order (SST-10): the oldest file
first, then only files whose older overlapping siblings are already selected, so
the batch size bound is the configured file-count threshold, not the overlap
closure. Ordinary inner-level compaction retains one chained source head and
one chained target head. Overlap repair instead gives each source its own head;
components above the configured fan-in use repeated bounded raw merges into
non-authoritative local scratch runs. Point versions and range-tombstone start/end events share
that stream. Every reader, retained event, merge container, boundary key, and
output buffer is charged to the derived compaction resource pool; genuine byte
exhaustion fails closed.

## L0 admission and progress

L0 slot usage counts published L0 files, every queued or in-flight immutable
generation capable of publishing another L0 file, and a non-empty active
generation. A transaction that consumes the last reserved generation may
complete, but the next transaction is rejected with `WriteStall` before WAL
admission. Disabling background compaction does not disable this ceiling.

The scheduler chooses work in this order:

1. The globally deepest complete-bound L1+ overlap component, including an
   underfull level.
2. Critical L0 debt, round-robin across affected column families.
3. The available overfull inner level with the highest ratio of bytes to its
   target. Equal ratios choose the deeper level within a family, and use the
   existing round-robin family order across families.
4. Ordinary soft-L0 work.

For a logical interval at level `i`, assign rank equal to the number of levels
remaining below it. With no admitted writes, use the lexicographic progress
measure `(number of complete-bound L1+ defect components, sum of interval ranks)`.
A successful repair removes one defect component at the same level; its output
may change the rank sum, but the first coordinate decreases. Ordinary compaction
does not introduce an L1+ defect, and advances or removes at least one source
interval, decreasing the second coordinate when the first is unchanged. This
argument does not require deepest-first selection: with no admitted writes,
each successful ordinary compaction decreases the rank sum whichever eligible
level has the highest ratio. It assumes admitted resources and successful storage operations; failures
before publication retain the old authority. A failed automatic compaction,
overlap repair included, holds back its own column family for a random delay
whose limit starts at one second, doubles with each failure up to 30 seconds and
is reset by the next publication of that family. Other families stay eligible
meanwhile, so a repair that always fails cannot stop their level-0 recovery. A
failed manual compaction reports its error to the caller at once. An ambiguous
durable intent fences compaction until recovery resolves the publication boundary. `compact_all()` returns success only
after the production debt predicate is clear; debt with no valid plan is an
invariant error. Files whose flush has not settled do not count: they belong to
their flush, and compaction takes them once the flush has settled.

Stalled writers are reconsidered only after L0, memory, disk, and cloud
pressure all clear. The architecture deliberately retains one global worker;
parallel compaction is a throughput optimization, not part of the cardinality
proof.

## Publication authority

Compaction publication keeps the existing complete-set ordering:

1. Finish and durably sync every output.
2. Persist the vector-valued output-durable intent.
3. Mirror any subset and then all outputs where cloud storage requires it.
4. Atomically switch the manifest from the complete input set to the complete
   output set.
5. Publish the refreshed in-memory snapshot.
6. Garbage-collect inputs.
7. Durably clear the intent.

Recovery interprets a crash before the manifest switch as old-set authority
and a crash at or after the switch as new-set authority. It never constructs a
partially visible replacement set. The test matrix exercises all eight cut
points, including partial and complete mirroring, by reopening persisted state
and replaying the production intent logic.

## Deterministic proof evidence

`should_prove_read_work_bounds_across_synthetic_manifest_cardinalities` builds
the real immutable index at 1, 1,000, 100,000, and 1,000,000 complete lower-level
intervals, plus the default hard L0 ceiling of 15. Test-only counters measure
metadata comparisons, per-snapshot `FileMeta` clones, modeled candidate reader
opens, and active SST cursor slots. Comparison accounting includes up to three
comparisons for every complete L0 file. The fixed L0 bound in this synthetic
profile does not constrain recovery backlog size. Actual-reader regressions
confirm that an equality-boundary point read opens two lower-level readers and
that a point in 128 disjoint L0 files opens only its matching reader with a
16 KiB metadata pool smaller than the full inventory. Legacy L0 bounds still
force reader checks.

`should_scan_disjoint_l0_inventory_when_metadata_pool_cannot_hold_all_readers`
scans 128 real L0 SSTs forward and backward with a 16 KiB metadata pool, retaining
one SST source. Separate regressions check overlapping and legacy bounds,
historical visibility, tombstone-only files, and equal-sequence source precedence.
A narrow range in that inventory opens one reader; an uncertain extra SST is
still checked in both directions.

`should_keep_compaction_work_bounded_across_ten_thousand_targets` feeds a
10,000-file target span to the real streaming input constructor and observes
two merge heads with resource ownership below the configured pool. The
partitioned-output resource test streams logical input several times larger
than its pool and asserts the recorded peak never exceeds that pool.

`should_prove_every_small_abstract_manifest_invariant`
enumerates all 4,096 occupancy states across three column families and four
levels. It uses the production admission, picker, and debt predicate, applies
each selected publication, and requires a strictly decreasing rank for these
non-overlapping layouts until every family is clear. Overlap repair adds the
first coordinate of the progress measure above. A separate hot-family schedule
must repeat `0, 1, 2, 0, 1, 2`.

`should_replay_every_compaction_publication_crash_point_to_complete_authority`
reopens and replays output durability, intent durability, partial mirror,
complete mirror, manifest switch, snapshot publication, input GC, and intent
clear states. Every recovered manifest is exactly the old set or the complete
new set.

The earlier counterexamples remain useful guards: a 100,000-file point lookup
formerly visited the whole lower level, a 65-target compaction formerly hit the
total-input resource limit, and disabled compaction formerly allowed continuing
L0 growth. The corresponding regressions now enforce indexed selection,
streamed target spans, and pre-WAL admission.

## Concurrent maintenance candidate

`compaction_concurrency` and `flush_concurrency` are independently configurable
from 1 through 64 and default to 1 pending qualification. Compaction slots keep
exact worker identities and range/input reservations through publication. The
picker skips reserved conflicts, admits at most one L0 job per family, keeps
repair exclusive and charges child budgets against one shared pool. Reusable
compute workers and bounded completion polling retain terminal ownership even
when a notification arrives early or is lost. Per-worker scratch scopes keep
cleanup proof independent of another job's scratch lifetime.
For inner levels, a per-family and per-level cursor advances after a job is
admitted, scans the remaining key range before wrapping, and is shared across
worker slots. Cursors are in memory and reset on restart. Their retained state
is charged to the shared compaction budget; admission reports a resource limit
if a cursor cannot be reserved.

Flush slots admit at most one generation per family and use the same bounded
global flush budget. Their exact flush IDs bind completion, retries and release.
Successful compaction publication requests another picker turn immediately;
deep debt does not need a new flush or the thirty-second timer. Progress still
depends on a non-conflicting plan fitting the configured budgets and terminal
storage service. Concurrent held-worker, fairness, budget and restart proofs
remain active qualification work; publication still serializes through the
existing intent/manifest gate until #910's ordered-cut protocol is wired.

## Commands

### Optional admission slowdown

`OpenOptionsBuilder::write_backpressure` accepts `WriteBackpressureConfig`.
Defaults preserve immediate admission and the existing hard stalls. Configured
soft limits cover published/reserved L0 slots, admitted memtable bytes and
estimated pending compaction bytes. The caller waits once, for at most the
configured admission window within its original response deadline; the loop
does not sleep. Expiry or lifecycle/lease cancellation before submission leaves
no queued write. Runtime hard checks remain authoritative when pressure races
with this advisory snapshot.

Pending bytes sum L0 bytes when its count/byte trigger is reached and excess
bytes over each compactable inner-level target, separately per family. The
terminal level is excluded. This is a scheduling estimate, not predicted device
I/O. An optional pending-byte hard limit participates in the existing stall
contract and is relieved by compaction publication.

Flush and compaction writers share one optional encoded-byte rate schedule.
It charges scratch and final writes in bounded chunks on their workers. Hard
pressure bypasses throttling so maintenance can release occupied slots; shutdown
keeps that bypass set while admitted work drains. Provider upload bandwidth is
outside this local output limit. Runtime metrics expose admission time/count,
rate-limited bytes and the pending-byte estimate separately from stalls. The
estimate is computed when metrics are read, so it does not need a configured
limit; only the limits keep a value for admission.
Sustainable-load latency, hard-stall reduction and rate tuning still require
the #908/#935 benchmark qualification; the optional controls imply no gain.

### Leveled-compaction sizing

`OpenOptionsBuilder::compaction_levels` accepts `CompactionLevelConfig`:
`l1_target_bytes` (default 40 MiB, positive), `level_multiplier` (default 10,
`2..=100`), `max_levels` (default 7, `3..=7`) and
`max_grandparent_overlap_bytes` (default 320 MiB; zero disables output cuts and
restores legacy source fragmentation). Level `n >= 2` targets
`l1_target_bytes * level_multiplier^(n - 1)`; invalid values fail at `build()`.
The same values feed the planner and the pending-compaction-byte estimate. A
store already holding SSTs at level `max_levels` or deeper refuses to open with
`InvalidArgument` before any file is touched; reopen with the original
`max_levels` to use it. Smaller targets deepen the tree sooner and raise write
amplification; the defaults are unchanged.

```text
cargo test --lib runtime::sst_read_view::tests::should_prove_read_work_bounds_across_synthetic_manifest_cardinalities -- --nocapture
cargo test --lib compaction::tests::should_keep_compaction_work_bounded_across_ten_thousand_targets -- --nocapture
cargo test --lib runtime::cardinality_proof_tests -- --nocapture
cargo test --lib runtime::state::tests::should_replay_every_compaction_publication_crash_point_to_complete_authority -- --nocapture
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic
cargo fmt --all -- --check
cargo check --release --workspace --all-features
cntryl-tools validate-tests
```

## Scale calibration and limitations

The million-interval model tests metadata shape, not a million on-disk SSTs and
not a 500-million-key latency run. The existing
[bounded compaction qualification](bounded-compaction-qualification.md)
measured and crash-verified 261.2 million logical entries with 238 remaining L0
files at its largest rung. Linear calibration of that observed metadata density
to 500 million logical entries is roughly 456 files, so the synthetic one-million
interval model is more than 2,000 times larger in catalog shape. This comparison
is calibration only; no 500-million-key timing is claimed.

The proof does not remove unavoidable linear costs:

- Manifest persistence and the shared catalog require `O(total SSTs)` storage.
- A catalog rebuild after a manifest file-set edit performs `O(total SSTs)` work
  before later snapshots can share it. Sequence and journal metadata edits reuse
  the existing read view.
- Legacy fallback and quarantined overlap levels are intentionally
  conservative and can exceed the tight candidate bounds until repaired.
- Range I/O scales with intersecting files and returned data.
- Compaction I/O and elapsed time scale with the complete source and target
  byte volume, even though active heads and owned memory remain bounded.
- Storage exhaustion, corruption, cancellation, invalid ranges, or a persistent
  provider failure may stop progress and return the exact blocking error.
