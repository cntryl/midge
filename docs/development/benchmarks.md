# Benchmarks

Midge benchmarks use `cntryl-stress` across every tier. Engine and composition
suites live in `crates/midge/benches/`. Compression, table, and WAL
benchmarks live with their owning packages under `crates/`.

For regression thresholds, cloud and hybrid guardrails, and external LSM
comparison rules, see [Performance Targets](performance-targets.md).
For previously evaluated leads and the evidence needed to reopen them, see
[Optimization Decisions](optimization-decisions.md).

## Running Benchmarks

For sustained compaction, set `MIDGE_COMPACTION_WRITES_PER_SEC` to a positive
integer before running `tier4_system_compaction_backpressure`. Omit it for
unpaced ingestion. The two pressure workloads report the offered rate (zero
means unpaced), admitted writes per second, commit p99 including retries, L0
bytes at each quarter of the window, peak engine reservations and the time
to drain below the configured L0 trigger after ingest stops. Drain includes
outstanding immutable memtables and active compactions. Compare matched
rates and retain hard stalls and any throughput shortfall in the report.

Run one suite:

```bash
cargo bench --locked -p cntryl-midge-core --bench tier1_hotpath_compression
cargo bench --locked -p cntryl-midge-table --bench tier1_hotpath_bloom
cargo bench --locked -p cntryl-midge-durability --bench tier1_hotpath_wal
cargo bench --locked -p cntryl-midge --bench tier2_subsystem_event_loop
cargo bench --locked -p cntryl-midge --bench tier4_ycsb_workload_a
```

Build every registered target without running its workload:

```bash
cargo bench --locked --workspace --all-features --no-run
```

Filter rows inside a suite:

```bash
cargo bench --bench tier2_subsystem_event_loop -- --workload 'direct_call'
```

List registered rows without running:

```bash
cargo bench --bench tier4_ycsb_workload_a -- --list
```

Choose a harness profile explicitly:

```bash
cargo bench --locked -p cntryl-midge-table --bench tier1_hotpath_bloom -- --profile smoke
cargo bench --bench tier4_ycsb_workload_a -- --profile default
cargo bench --bench tier4_ycsb_workload_a -- --profile release
```

Emit machine-readable output:

```bash
cargo bench --bench tier4_ycsb_workload_c -- --json
```

Stress artifacts are written under `crates/midge/target/stress/{suite}/` as `latest.json`,
`latest.md`, and `latest.txt` plus timestamped copies.

The bounded compaction qualification needs explicit dataset, path, and output
arguments. It is excluded from plain `cargo bench` by its existing `failpoints`
feature requirement; use the commands in
[Bounded Compaction Qualification](bounded-compaction-qualification.md).

The controlled checkpoint target requires the explicit `checkpoint-bench`
feature and dedicated Tier 4 workflow modes. Run the actual same-SHA
construction smoke before its nine fresh release processes, then retain the
native diagnostic trust and all invalid attempts during readback. See
[Checkpoint Write Amplification](checkpoint-write-amplification.md) for the
fixed cells, commands, gate and filesystem-issued byte limits. The
[recorded hosted outcome](checkpoint-write-amplification.md#recorded-hosted-outcome)
has nine fresh release attempts: cells B and C miss the snapshot payload
target in all three repeats, and A has one time miss. This is historical
engine-Fs evidence, not approval to change checkpoint cadence or a physical
device cost measurement.

The Tier 2 read amplification target opens a local Engine with three overlapping
flushed SSTs. It records Engine point-read amplification and block-cache deltas
alongside point-only and mixed point/short-scan throughput. The metrics are
captured outside the measured window, and scans are excluded from the
point-read amplification denominator. Cache and bloom observations cover the
whole measured workload.
Its row names and results start a new baseline; old simulator numbers cannot
be compared with Engine throughput or block counts.

The Tier 2 hybrid durability lag target runs one client against the in-memory
object-store simulator and reports commit latency next to how far cloud
durability trails it. A sampler reads `wal_local_durable_seq`,
`wal_cloud_durable_seq`, and `current_sequence` every 10 ms for the lag in
sequences; every 64th `cloud_async()` commit waits on `wait_cloud_durable` for
the lag in time; provider requests and uploaded WAL bytes come from the
simulator. A row refuses to report when the sampler managed fewer than half
the expected ticks. The local `sync()` row is the floor.

The Tier 2 baseline matrix target supplies the absolute reference rows for
performance evidence deferred to 0.6.0:
fillseq, fillrandom (buffered and sync), readrandom against a
memtable-resident set and after a cold reopen, and seekrandom, each one
operation per transaction with 16-byte keys and 100-byte values on a fresh
local directory with production defaults. Its rows are named after the
`db_bench` workloads they are shaped like; a `db_bench` run is context, not a
parity claim. Performance evidence records absolute results for an exact source
SHA; the absolute matrix does not block 0.5.0 publication. See
[the baseline procedure](baseline-procedure.md).

Use these GitHub Actions workflows on Ubuntu runners:

| Workflow | Workloads | Trigger |
| --- | --- | --- |
| **Benchmark Tiers 1-3** (`bench-tiers.yml`) | All three tiers, with one Cargo target per job. | Manual or daily |
| **Benchmark Tier 4 Integration** (`bench-integration.yml`) | One full-engine scenario per job. | Manual or daily |
| **Benchmark Tier 5 Endurance** (`bench-endurance.yml`) | One sustained pressure workload per job. | Manual or daily |
| **Benchmark Tier 6 Soak** (`bench-soak.yml`) | One mixed local or cloud workload per job. | Manual or daily |
| **Benchmark Source Overlay** (`bench-source-overlay.yml`) | Run a historical Tier 2 or Tier 4 benchmark source against another commit. | Manual |

Manual dispatch defaults to `standard`. All scheduled benchmark runs use `full`.

| Profile | Tiers 1–3 native harness | Integration scenario | Endurance and Soak workload |
| --- | --- | --- | --- |
| `smoke` | `smoke` | Short window or complete system cycle | 60 seconds |
| `standard` | `default` | 10-minute window where applicable | 10 minutes |
| `full` | `lab` | 60-minute window where applicable | 60 minutes |

Tiers 1–3 use the native harness profile defaults, subject to individual
benchmark settings. Integration uses one measured sample without native warmup
for smoke and full, and five measured samples with one warmup for standard.
All Endurance and Soak profiles also use one measured sample without native
warmup.
Existing Cargo target and workload names remain valid.

For benchmarks with dedicated setup, use the direct procedures for
[checkpoint write amplification](checkpoint-write-amplification.md),
[bounded compaction qualification](bounded-compaction-qualification.md), and the
provider-backed durability lag diagnostic (`tier5_hybrid_durability_lag` with
`--features stress-soak` and Sqrzl for cloud cases).

Use **Benchmark Source Overlay** (`bench-source-overlay.yml`) when a historical
Tier 2 or Tier 4 checkout needs a benchmark file from a second commit. Select the
tier, target, and workload, then supply the benchmark file's commit SHA in
`benchmark_ref`.

YCSB, streaming and backpressure keep one engine through the selected measured
window. Profile-aware fixed-count system cases repeat complete bounded cycles,
retaining each cycle's checks; their long-run clock includes setup and teardown
and can exceed the window by the final cycle. Smoke keeps the original timing
boundaries and workload warmups.

Some integration diagnostics retain a fixed workload at every profile: the
grandparent compaction cases, time-ordered ingest, cloud inventory recovery,
and unflushed WAL replay. Their duration depends on the work performed, not the
selected window. A single full-profile sample does not establish run-to-run
variance; compare independent runs when assessing a performance change.

Tier 5 divides its selected duration across its concurrency or family-count
stages; Tier 6 runs one continuous stage. Sqrzl workloads exercise emulated
provider protocols rather than live-provider capacity.

Tiers 5 and 6 call the shared `bench-stress-workload.yml` workflow. Cloud
workloads wait for the Sqrzl service container to report readiness.
The container's request budget accommodates concurrent SST validation during
recovery. All workflows run benchmarks through Cargo and attempt to upload
reports and workload artifacts from `target/bench-reports/` even after failure.

The former checkpoint campaign modes are retired. The specialized source-pair,
construction-smoke, and readback procedures below and in the campaign documents
describe historical qualification evidence.

For a direct Tier 4 standard run, supply both the workload profile and the
matching native duration:

```bash
MIDGE_BENCH_PROFILE=standard cargo bench --bench tier4_ycsb_workload_a -- \
  --workload 'tier4_ycsb_workload_a::tier4_ycsb_a_memory_1_client' \
  --profile smoke --sample-duration-ms 600000 --timeout-secs 1500
```

Use `MIDGE_BENCH_PROFILE=full`, `--sample-duration-ms 3600000` and
`--timeout-secs 4500` for an hour. Direct invocations without the workload profile
keep their existing short Tier 4 windows. A fixed-cycle case rejects a native
measurement shorter than its selected standard/full window.

Midge's adversarial workloads use the opt-in `stress-soak` bench targets.
The feature gates both Tier 5 and Tier 6, so a plain `cargo bench` cannot start
an hours-long run. Local Tier 5 runs use one hour per workload/backend
concurrency sweep; Tier 6 uses one hour per composite soak. Short smoke runs
can set `MIDGE_TIER5_DURATION_SECS` or `MIDGE_TIER6_DURATION_SECS` to a smaller
positive value. Sqrzl protocol cases use the local emulator at
`MIDGE_STRESS_SQRZL_ENDPOINT` (default `http://127.0.0.1:9000`); they measure
those protocol surfaces and do not claim live-provider capacity. Namespace
setup reads `SQRZL_SECRET_ACCESS_KEY`, which must match the Sqrzl credentials;
the benchmark workflows set it for their local emulator jobs.

The Tier 5 hot/cold workload sweeps 1, 4, and 16 hot column families alongside
one read-only family. Writers overwrite the same two keys in each family in
a single synced transaction. Concurrent readers check family identity,
monotonic visibility, and agreement between point reads and scans within one
snapshot. Each stage checks the last acknowledged generation after reopen.

```sh
MIDGE_TIER5_DURATION_SECS=9 cargo bench --features stress-soak \
  --bench tier5_stress_workloads -- --workload tier5_multi_family_hot_cold_local \
  --profile smoke --no-progress-timeout-secs 60 --timeout-secs 180
```

Tier 5/6 workflows set a 60-second `cntryl-stress` no-progress watchdog.
Only successful client operations advance workload progress; retryable
rejections and background database growth do not reset that watchdog during
client stages or shutdown. Workload artifacts under `crates/midge/target/midge-stress/`
include status, stage latency and saturation summaries, per-client snapshots,
phase timings, resource samples, shutdown results, and flush/reopen or
cloud-cache-loss verification summaries. `ResourceLimit` and `WriteStall` responses are
reported as saturation; repeated responses back off exponentially up to 256 ms
and the delay decays only after 32 successful operations. The accumulated
backoff is recorded separately. Sqrzl Tier 5 sweeps cover 1, 2, and 4
clients; Tier 6 uses four local clients and two Sqrzl clients. The resource
sampler follows database-file changes only during flush and recovery, so the
no-progress heartbeat reflects observed storage work in those phases.
Client snapshots are published atomically before the first operation,
periodically during the stage, and at completion or a terminal error. They
retain partial counters if the external watchdog abandons the worker;
`cntryl-stress` supplies the authoritative timeout receipt. Artifact collection
finalizes abandoned workload status from that receipt and preserves emulator
logs before teardown. Completed-stage totals and partial-stage counters are
reported separately.

Shutdown calls use a 45-second caller budget, leaving 15 seconds before the
workflows' 60-second watchdog to record the result and unwind. A stricter
watchdog selected on the command line can expire earlier. Runtime worker joins
continue to retain fencing after a caller timeout. Phase traces show those
joins without treating them as successful workload progress. Sqrzl
workloads use a 5-second cloud WAL seal window to batch objects during the long
sweeps. Data mismatches, failed recovery, a stalled workload, or the hard
benchmark deadline fail the run.

## SST Point Layout

The [SST V12 design proposal](sst-v12-design.md) records the layout, measurements and open decisions.

Run all three targets on the same machine. Repeat each command in three fresh
processes and keep the timestamped reports in each crate's `target/stress/`.
Treat noisy rows as inconclusive.

```bash
cargo bench --locked -j 2 -p cntryl-midge-table --bench tier1_hotpath_sst_layout -- --profile default --samples 7 --warmup-samples 2 --micro-sample-duration-ms 120 --no-progress
cargo bench --locked -j 2 -p cntryl-midge-table --bench tier2_subsystem_sst_layout -- --profile default --samples 7 --warmup-samples 2 --no-progress
cargo bench --locked -j 2 -p cntryl-midge --bench tier2_subsystem_sst_verified_open -- --profile default --samples 7 --warmup-samples 2 --no-progress
```

For each 8, 16, 32 and 64 KiB page target, the
[shared fixture](../../crates/table/tests/fixtures/layout.rs) writes 65,536
distinct 16-byte probe keys, a key with 8,192 versions and two additional
keys for range deletion and expiry. Values are seeded 100-byte payloads.
Before timing, the fixture verifies the V12 file, checks the deletion and
expiry boundaries, and compares lookup results with the fixture's reference
states. Run the pinned V5 baseline separately for a format comparison.
Run `cargo test --locked -j 2 -p cntryl-midge-table --test sst_layout` to
check eviction, reopen and memory release without timing the workload.

Tier 1 measures a 50% hit mix and the oldest snapshot with resident data
and metadata. Tier 2 opens a fresh reader for a single hit, 32 dispersed
lookups and the oldest snapshot. It disables the engine block cache and
allows a warm OS cache. The snapshot scans cover both directions and emit one
state per visible point key, including tombstones. The harness checks exact
equality with the fixture under the same range coverage, snapshot and clock
before timing the 32-state short scan,
the 65,539-state full scan and the three-state historical scan. The separate
V12 raw walk visits 65,536 physical versions and uses its own unit.

The verified-open benchmark uses one selected V12 file per page size. It
verifies the publication before timing, then opens a fresh handle and reads
the same key in each sample. Compare `v12_direct_first` with
`v12_verified_first` to measure the cost of the selected local open, including
the full-file digest. The V12 metadata and decoded-byte observations count
reader traffic after selection.
The file size reports the additional bytes hashed on each verified open.

Use the Tier 1 `warm_raw_mixed_64k` workload for a matched warm point-routing
comparison. It uses 65,536 seeded 100-byte values, 512 dispersed probes with
equal hits and misses, a 48 MiB read budget and a 12 MiB data cache. The setup
verifies the expected point states and warms the full batch. Compare this row
with the same fixture and raw lookup on the pinned V5 baseline. The existing
`warm_64k` row measures the reader API with expiry and range handling.

Compare the separate V5 baseline and `v12_partitioned` at each page size
with the same workload and timing boundaries. Keep the earlier point-only
repacker results separate. The V5 metadata metric counts the stored extent
beyond the last point page. V12 reports the tail request and additional
index traffic, including repeated reads. The first-hit
observation uses the first fixture key. The oldest-snapshot page count excludes
the index. The timed probes target point keys. A format decision also requires
measurements of overlapping deletes, writer costs, verification and recovery
paths, memory limits and provider request counts.

## Comparing Changes

Build registered benchmarks with `cargo bench --no-run`, then run the relevant
tiers on the same runner for both base and candidate revisions. For a performance
pull request, attach the commands, measurements, and summary. Add a target to
`Cargo.toml` before advertising it in this guide.

Run comparisons on an otherwise idle host. Concurrent tests, browser automation,
and filesystem indexing can change CPU scheduling and disk latency enough to
make variance reports unsuitable for optimization decisions. Repeat a noisy row
after the competing load ends before changing its workload or trust class.

## Tier Model

- Tier 1: hot-path microbenchmarks. Small, deterministic, allocation-aware
  rows that answer one tight latency question.
- Tier 2: subsystem rows. Fixed-operation batches that measure one subsystem
  surface under realistic internal work.
- Tier 3: system rows. Duration-based engine scenarios that exercise real
  storage/runtime behavior.
- Tier 4: workload rows. Duration-based end-to-end workloads such as YCSB.

Tier 3 owns clean open/drop lifecycle coverage over empty persisted state.
Tier 4 owns recovery and reopen measurements once persisted state (WAL,
manifest, flush, or compaction layout) changes the recovery question.

`cntryl-stress` derives the benchmark mode from the tier:

- Tier 1: micro timing
- Tier 2: fixed operations
- Tier 3-4: fixed duration

Do not force old fixed-op throughput semantics into Tier 3 or Tier 4 main rows.
For YCSB and other throughput workloads, the benchmark question is sustained
throughput over a fixed measured window.

## Trust Classes

Each row is classified in artifacts and reports:

- `gate`: semantically correct, stable enough to participate in perf gating,
  and free of blocking diagnostics
- `diagnostic`: intentionally tiny, capped, or otherwise useful but not a perf
  gate
- `experimental`: still visible, but the measured question or normalization
  still needs follow-up
- `invalid`: known-bad semantics or blocking diagnostics

Only `gate` rows drive performance quality and regression gates. Non-gate rows
still run and still appear in the reports.

## Unit Semantics

Every batch-style row should declare the measured logical unit so the report
shows the question directly instead of a bare `ns/op`.

Use these metadata and parameter keys:

- `measurement_mode`: derived by the harness; `micro`, `fixed_ops`, or
  `duration`
- `logical_unit`: what one counted operation means, for example
  `engine_put_commit`, `sst_point_lookup`, or `block_byte`
- `items_per_batch` and `lookups_per_batch` when the counted operation is a batch
- `batch_per_logical_operation = 1` for a row whose counted unit is one batch;
  `cntryl-stress` requires an explicit normalization basis for batch rows
- `operations_per_client`
- `validated_micro`
- `trust_class`

Examples:

- `800 ns/block` for a Tier 1 compression row counted by blocks
- `31.2 us/transaction`
- `185.4 Kops/s` with `question=logical_unit=transaction, mode=duration`

The displayed unit must match the measured count. A row that counts 100 batches
of 1,000 lookups reports time per batch and records `lookups_per_batch = 1000`
and `batch_per_logical_operation = 1`.
To report time per lookup, it must count 100,000 lookups instead. Metadata alone
does not divide the measured time.

The corrected Tier 1 batch and compression units change report labels and
comparison meaning. Start a new saved baseline for those rows before using them
to judge a code optimization.

## Authoring Rules

### Tier 1

- Keep setup out of the measured closure.
- Precompute data, buffers, and lookup windows.
- Vary inputs when the row is small enough to risk dead-code elimination.
- Accumulate observable outputs with `black_box`.
- Use `validated_micro = "true"` only after anti-DCE is explicit.
- Intentionally tiny rows should default to `trust_class = "diagnostic"`.

### Tier 2

- Count the actual logical work completed by each batch.
- Set `logical_unit` on every `measure_batch` row.
- Prefer singular units such as `cache_block_access` or `transaction`, not
  vague names like `batch`.

### Tier 3-4

- Measure sustained behavior over a fixed duration.
- Use `ctx.measure_batch(...)` when the harness owns the timing window.
- Use `ctx.record_external(...)` or local helpers built on it when the
  benchmark must own concurrency or wall-clock timing directly.
- Main throughput rows should not mix fixed-op and duration semantics inside one
  workload family.

## Profiles

- `smoke`: fastest diagnostic pass
- `default`: normal day-to-day benchmark profile
- `lab`: longer exploratory runs
- `release`: release-quality gate profile

`STRESS_PROFILE` can set the default profile for local runs.

## Interpreting Reports

Human and markdown reports now surface:

- the metric unit
- the logical unit
- the normalization basis
- the measurement mode
- the trust class

Tier 4 YCSB A–F rows also record measured-window write stalls, WAL appends,
cache hits and misses, SST candidate checks, data-block reads, and cloud WAL
upload outcomes. `cache_hit_ratio` is a 0–1 ratio. These observations are
captured outside the timed window; asynchronous cloud WAL upload failures also
contribute to the row's correctness failures.

YCSB duration workers update a shared timestamp only when
`MIDGE_YCSB_WATCHDOG` is set or `MIDGE_YCSB_HEARTBEAT=always` enables the
measurement control. The `worker_heartbeat` parameter records the choice.
For a paired run, leave the watchdog off and alternate between an unset
heartbeat control and `always` on the same source revision.

Each client reports completed operations, actual write retries, cancellation,
p50 and p99 latency, and time inside and outside completed operations. The
elapsed time covers the worker loop after the staggered start. Time outside
completed operations includes loop overhead and any interrupted final step.
An uncaught worker error fails the sample.

That output is the truth surface for deciding whether a row should stay a gate,
move to diagnostic, or be rewritten.
