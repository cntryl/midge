# Production Module Test Backfill Map

This rolling map records current workspace source ownership and behavioral test
backfill progress for the approved Jev-guided plan. It is separate from
[invariant-evidence.md](invariant-evidence.md), whose exact
source references remain frozen to its recorded historical revision.

## Baseline and method

The initial clean `main` baseline for this walk was
`ccb99358664423b97f4e0966eeefbbdd06e6d9c7`. The first SST-name slice merged as
`e65874fb3eec6d92a7ce4fb4b91df1a185f4665c`. The buffered-read slice merged as
`dee40d43312f02cddbbfeb72936fe282c2ee1b37`. The TTL-helper slice merged as
`65bee91dfddb61bb35ddfb5b80ac644c3157d86f`. The rate-reader slice merged as
`d84e7891d1d7f9852558e4866da7720ffb5cf1f8`. The filesystem-location slice
merged as `e28f4aef77f9800a7d054b26720d57ea3b2ce477`, the current base for this
rolling crosswalk before the telemetry map; that map merged as
`4d01161feb71408b59fbfee6d3f84a377558abe2`. The concurrent resource-budget
slice merged as `0ca34bff52b039ae68c12d57ad765bec4dfa2879`, the current base for
this crosswalk. The durable whole-file helper slice merged as
`25a1dc0001f081568d840dfdc10673dc95bba9c3`. The WAL append/footer receipt
slice merged as `7fa119871b3c48bbe1ecb7ee7cb0ba7ef5250454`, the base for the
current writer-effect slice. The writer-effect slice merged as
`410967d3963d1e114f41caa5496d7b89e74dcb55`, and writer-authority coverage
merged as `e5ced35e3f894be5ea18eada10dcf6a330aeb28e`, the base for the current
cloud-manifest slice. The scoped leader-store release test merged as
`f4099c67cb657b267e121b780dab9877d3f45c5e`, the current base for the SST trie
overflow fix. The overflow fix merged as `8ac3b3d5e4e7f1827d8656715909087e02366f80`,
the base for the lower-bound seek slice. That slice merged as
`9d6b8dee0e8da3fd71be6de63a47e8613f34eb58`, the current base for the Table
leaf crosswalk. `cargo test --locked --workspace` passed on `e65874fb`. The five
source trees contain 672 Rust files in total, including test-only modules and
support files; this raw count is not a production-module count.

The 65-item catalog remains the starting index for cross-cutting contracts.
The source areas below are the current crate ownership roots. A `Pending` row
means its leaf modules and behavioral boundaries have not yet been walked; the
presence of an existing test suite alone does not close that row. Each completed
slice records its actual owner path, focused command, Jev checkpoint decisions,
result scope, and any unqualified consumer boundary.

| Crate and source ownership roots | Catalog contract index | Existing behavioral test entry points | Status |
| --- | --- | --- | --- |
| Core: `crates/core/src/{cloud_layout.rs,codec.rs,common/,failpoints.rs,io/,telemetry/,types.rs}` | `FORMAT-*`, `RES-*`, `PROG-*`, plus filesystem and codec contracts not yet represented by a dedicated catalog ID | `crates/core/src/**/tests.rs`, `crates/core/src/io/conformance_tests.rs`, `crates/core/tests/compression_compatibility.rs`, and production consumers in the other crates | Leaf modules crosswalked below. Direct backfill slices: `io/buffered_read.rs`, `io/location.rs`, `io/whole_file.rs`, `common/time.rs`, `common/write_rate.rs`, and concurrent admission in `common/resource_budget.rs`; existing production-path evidence mapped for `telemetry/{names,otel,propagation,recovery_progress}`. |
| Durability: `crates/durability/src/{lease/,metadata/,wal/}` | `AUTH-*`, `WAL-*`, `CLOUD-*`, `SST-8`, `SST-9`, `ACCT-*`, `PROG-*`, `FORMAT-*` | `crates/durability/src/**/tests.rs`, `crates/durability/tests/`, and Midge recovery/authority suites | Production leaves crosswalked below. Direct backfill slices: WAL append/footer receipt completion, writer-effect helper, writer-authority admission/dispatch, and cloud-manifest version-key validation; remaining scenario classes continue to be qualified. |
| Table: `crates/table/src/{memtable/,sst/}` | `SST-1`–`SST-7`, `SST-10`, `TX-*`, `FORMAT-*`, `RES-*` | `crates/table/src/**/tests.rs`, `crates/table/tests/block_cache_lifecycle.rs`, and Midge SST/transaction suites | All 50 production source files are crosswalked below. The SST trie varint-overflow defect in issue #1428 is fixed; a bounded `TrieReader::seek_next` oracle slice found no defect in its named scenarios. Issue #1432 tracks the BloomWriter invalid-target and `p=1.0` sizing defect, with a test-first fix recorded below. Broader scenario-class backfills remain open. |
| Storage: `crates/storage/src/{cloud/,config/,filesystem/,hybrid/,inventory.rs,object_store.rs,providers/,remote_block_cache.rs,remote_sst.rs,simulated.rs,retained_callback.rs,write_receipt.rs}` | `CLOUD-*`, `AUTH-*`, `RES-*`, `PROG-*`, `ACCT-*` | `crates/storage/src/**/tests.rs`, `crates/storage/src/backend_contract_tests.rs`, and Midge cloud/provider qualification suites | Pending |
| Midge: `crates/midge/src/{bin/,compaction/,config/,diagnostics.rs,engine/,interfaces/,runtime/,otel.rs}` | `AUTH-*`, `TX-*`, `WAL-*`, `SST-*`, `CLOUD-*`, `LIFE-*`, `BACKUP-*`, `RES-*`, `PROG-*`, `ACCT-*`, `FORMAT-*` | `crates/midge/src/**/tests.rs` and `crates/midge/tests/` | Pending |

### Table leaf-module crosswalk

This inventory covers all 50 production `.rs` files under `crates/table/src`.
The other 15 Rust files are test-only modules and fixtures, including the
`skiplist/loom_tests.rs`, SST factory and reader test trees, and
`fs/regression_tests.rs`; they are listed as evidence under their owners below.
The table maps existing evidence and current limits. Passing suites do not by
themselves close every scenario class in these modules.

| Production modules | Contract surface | Existing behavioral evidence and disposition |
| --- | --- | --- |
| `crates/table/src/lib.rs`, `memtable/mod.rs`, `sst/mod.rs` | Crate and subsystem exports; memtable read/write, sequence visibility, TTL, range tombstones, flush bounds, and version reclamation are implemented by the owners below. | `memtable::tests` and `sst` consumer suites exercise public paths. The crate and subsystem roots only re-export types and modules; no separate state-transition test is needed. |
| `crates/table/src/memtable/{range_tombstone_index.rs,size_bound.rs,skiplist.rs,skiplist/cursor.rs}` | Version chains, snapshot-visible range cursors, tombstone coverage over half-open ranges, bounded fragmented-tombstone indexing with linear fallback, and conservative point/range/flush size estimates. | `memtable::tests`, `range_tombstone_index::tests`, `skiplist::tests`, `skiplist::cursor::tests`, and `skiplist::loom_tests` cover visibility, range boundaries, nested/adjacent tombstones, generated reference comparisons, admission/refusal, concurrent writers, and reclamation. `size_bound.rs` is exercised through memtable reservation and SST factory size-preflight tests rather than a dedicated module suite. Other hierarchy shapes and concurrency schedules remain scenario-specific. |
| `crates/table/src/sst/{data_block.rs,encoding.rs,types.rs}` | V5 restart-directory layout and continuation bits; format-aware entry encoding/decoding; block handles, footer versions, SST metadata, and range tombstone serialization. | `encoding::tests` covers compact headers and malformed optional fields; `types::tests` covers footer sizing/version and handle boundaries, metadata and tombstone round trips, and malformed counts. `data_block.rs` behavior is reached through `reader_io` V5 restart tests and SST regression tests for boundary entries, repeated keys, and long keys. Other corrupted-directory combinations remain for focused scenario review. |
| `crates/table/src/sst/{identity.rs,traits.rs}` | Recorded size/CRC/summary proof policy and comparison; reader, writer, and factory trait defaults, bounded scans, typed entries, and finalization. | `identity::tests` covers legacy versus required proof, missing size/CRC, CRC mismatch, and summary-bound mismatch. `traits::tests` covers trait-object dispatch, default writer methods, ordered/ranged scans, binary keys, range-tombstone refusal, and finish helpers. Concrete filesystem implementations are covered separately below. |
| `crates/table/src/sst/bloom/{mod.rs,block_bloom.rs,reader.rs,writer.rs}` | One-sided membership (inserted keys must never be rejected), persisted header and payload validation, adaptive hash count, and block-to-filter offset mapping. | `reader::tests`, `writer::tests`, and `block_bloom::tests` cover round trips, key presence, rate/size behavior, valid and out-of-range `k` boundary values, malformed sizes and offsets, and owned/borrowed probe parity. `reader_io/tests/block_bloom_fpr.rs` covers filter use on the full SST read path. The public writer now validates its caller-supplied target before sizing, including the valid `p=1.0` minimum-size boundary; production data-block construction continues to use its fixed rate. |
| `crates/table/src/sst/cache/{config.rs,key.rs,value.rs}` | Policy selection and cache sizing configuration; stable SST/block-kind shard hashing; retained payload handles and charged entry size. | `key::tests` covers deterministic distribution and boundary inputs; `value::tests` covers empty/large payload sizing and shared payload ownership. `config.rs` is a value mapping without independent state; configuration is exercised by `BlockCache` construction and policy-selection tests. |
| `crates/table/src/sst/cache/{metrics.rs,mod.rs,shard.rs}` | Per-shard and aggregate capacity, admission, eviction, invalidation by SST identity, hit/miss/eviction accounting, and concurrent visibility. | `metrics::tests`, `shard::tests`, and `cache::tests` cover counters and rate boundaries, exact/zero capacity, oversized metadata/data, stale admissions, racing gets and evictions, policy state cleanup, and distribution across shards. `crates/table/tests/block_cache_lifecycle.rs` covers the cache lifecycle through its production owner. |
| `crates/table/src/sst/cache/policy/{mod.rs,clockpro.rs,lru.rs,tinylfu.rs}` | Policy factory and common access/remove/evict/clear contract; bounded CLOCK-Pro, LRU, and TinyLFU victim state. | Each policy has direct tests for admission and victim order, removal, clear, small/empty capacity, stale-victim repair, and bounded metadata. LRU and CLOCK-Pro have concurrent or repeated-eviction coverage; TinyLFU has frequency-window overflow and residency-bound coverage. |
| `crates/table/src/sst/index/{mod.rs,profiler.rs,tuner.rs}` | Bounded key-structure profiling and deterministic sparse-versus-trie selection at structural thresholds. | `profiler::tests` covers binary, repeated, random, hierarchical, long-key, prefix-frequency, and bounded-metadata inputs. `tuner::tests` covers both index choices at prefix, entropy, branching, SST-size, and boundary thresholds, plus persisted kind conversion. |
| `crates/table/src/sst/trie/{mod.rs,builder.rs,encoding.rs,node.rs,reader.rs,writer.rs}` | Sorted boundary-key construction, serialized trie validation, exact/prefix/lower-bound lookup, and accelerator block IDs. | Builder, node, writer, encoding, and reader tests cover sorted-order refusal, prefix keys, binary keys, graph checks, malformed lengths/references, and lookup paths. The overflow regression in issue #1428 is fixed. `should_seek_next_as_first_stored_key_at_or_after_query` adds a finite reference-oracle matrix; arbitrary key bytes and the full sparse-index consumer remain outside that slice. |
| `crates/table/src/sst/{read_amp_metrics.rs,read_memory.rs,read_path_metrics.rs}` | Saturating read-amplification and path counters; mandatory/optional read-memory admission, engine-share borrowing, idle-reader reclamation, and settled charge ownership. | `read_amp_metrics::tests` and `read_memory::tests` cover zero reads, average and violation rates, concurrent counter updates, optional versus mandatory admission, cache/reader reclamation, and returning borrowed capacity. `read_path_metrics.rs` has no direct module suite; its reader and runtime-diagnostics consumers are mapped under Midge. |
| `crates/table/src/sst/fs/{mod.rs,factory_io.rs,factory_io/pipeline.rs,factory_io/sink.rs,scratch.rs}` | Filesystem-safe SST paths and identity; sorted and legacy writers; bounded block/index/filter/trie staging; write limiting; reservation lifetime; scratch ownership and confirmed cleanup. | `factory_io::tests`, `factory_io::size_preflight_tests`, `factory_io::tests::write_rate`, inline pipeline tests, `scratch::tests`, and `fs::regression_tests` cover injected filesystem routing, sorted-order refusal, exact output, size/admission boundaries, write limiting, finalization failures, path traversal/symlinks, and scratch cleanup. |
| `crates/table/src/sst/fs/reader_io/{mod.rs,block_index.rs,index.rs,io.rs,progress.rs}` | Reader open and footer/metadata loading; sparse index validation and trie-bracket search; block-handle decoding and reads; full-file verification; bounded summaries and retained metadata charges. | `reader_io::tests` and nested `block_bloom_fpr`, `damaged_block_size`, `duplicate_successor`, `metadata_charge`, `restart_v5`, and `version_run` suites cover format refusal, corrupted handles/offsets/checksums, trie and sparse lookup, duplicate boundaries, metadata limits, verification, and range/version summaries. `progress.rs` is exercised through open, summary, and raw-cursor paths; remote filesystem transport is owned by storage and is not qualified here. |
| `crates/table/src/sst/fs/reader_io/{scan.rs,state.rs}` | Point and range scans over decoded restart intervals; snapshot/TTL state selection, duplicate-version resolution, range-tombstone visibility, bidirectional iteration, and resource charging. | `reader_io::tests` and nested `scan_interval_reuse`, `scan_key_arena`, `scan_readahead`, `restart_v5`, `version_run`, and `duplicate_successor` suites cover forward/reverse bounds, corruption during iteration, cross-block versions, retained scratch, key memory, and scan read-ahead. More state-order and failure timings remain subject to the invariant crosswalk. |

### Core leaf-module crosswalk

These rows map every core source module to its behavior surface and executable
evidence. The all-features core unit suite passed 284 tests at the current
crosswalk point. “No separate test” means the file only declares or re-exports
modules and types; its behavior is exercised by the owning module or public
consumer suites.

| Production module | Contract surface | Existing behavioral evidence and disposition |
| --- | --- | --- |
| `crates/core/src/lib.rs`, `common/mod.rs`, `io/mod.rs` | Public re-exports and default storage I/O timeout; no independent state transition. | Core public types and I/O are consumed by durability, table, storage, and Midge tests; no separate test needed for re-export-only files. |
| `crates/core/src/cloud_layout.rs` | Canonical SST and compaction-partition names, safe persisted relative paths, distinct lifecycle object classes. | `cloud_layout::tests` covers round trips at numeric boundaries, ordering, canonical rejection, unsafe path forms, and object-key layout; 11 tests passed in the core suite. |
| `crates/core/src/codec.rs` | Stable compression tags, deterministic policy selection, threshold boundaries, bounded decode output, malformed compressed blocks, and borrowed WAL payload behavior. | `codec::tests` covers all valid/invalid codes, all policies, threshold boundaries, oversized declarations and round trips; `crates/core/tests/compression_compatibility.rs` covers the public compatibility path. |
| `crates/core/src/common/deadline.rs` | Caller start time is charged to the budget; operation timeout is capped by remaining deadline and rejects expired work. | `common::deadline::tests` covers fresh/expired deadlines, earlier caller start, short/ample remaining budget, and provider refusal after expiry. |
| `crates/core/src/common/deadline_scope.rs` | Cancellation, deadline, admitted mutation ownership, uncertain completion, and completion/cancellation races share one scope transition. | `common::deadline_scope::tests` covers bounded views, owner cancellation, late completion, unresolved mutation, uncertainty snapshots, and racing transitions. |
| `crates/core/src/common/error.rs` | Storage errors retain no-space, timeout, retryable pressure, fatal, fenced, resource-limit, and unknown-write-outcome distinctions. | `common::error::tests` covers quota classification, backpressure, fatal loss, fencing, permanent resource refusal, and uncertain writes. |
| `crates/core/src/common/latency_histogram.rs` | Monotonic bounded bins and summaries preserve counts and upper bounds without storing samples. | `common::latency_histogram::tests` covers bin boundaries, summary upper bounds, and the empty histogram. |
| `crates/core/src/common/resource_budget.rs` | Child and parent admission, reservation split/merge/resize, contention provenance, shared credit, rollback, and retry. | Hierarchy, shared-credit, contention, resize, and `should_unwind_concurrent_sibling_admission_before_retrying` tests cover those scenarios. The concurrent sibling slice passed 1/1; details are recorded above. |
| `crates/core/src/common/resource_budget/owners.rs` | Owner diagnostics remain bounded, observational, and conserved through reservation transfers. | `resource_budget::owners::tests` covers transfers/lending, overflow labels, and parent-headroom capacity classification; 3 tests passed. |
| `crates/core/src/common/time.rs` | TTL conversion saturates; expiration is inclusive; observed wall time does not move backward. | Six direct `common::time::tests` plus selected WAL, SST, and engine TTL consumer suites passed; details are recorded above. |
| `crates/core/src/common/write_rate.rs` | Per-read byte cap, charging only returned bytes, and source I/O error preservation. | Four direct `common::write_rate::tests` and the table shared-writer scheduling test passed; the limiter-acquire error mapping remains explicitly unqualified. |
| `crates/core/src/failpoints.rs` | Failpoint settings are isolated to the owning test/workers; unrelated work passes instead of waiting behind the test gate. | `failpoints::tests` covers unowned workers, joining workers, queued-writer deadlocks, owner teardown, hidden/pass-through settings, engine scopes, and configured adapter paths. |
| `crates/core/src/io/buffered_read.rs` | Aligned bounded read windows reuse work, clip EOF, reject short immutable ranges, and preserve provider errors. | Eight direct `io::buffered_read::tests`, including concurrent reuse and a later-window provider failure; details are recorded above. |
| `crates/core/src/io/durable_dir.rs` | New directory entries sync their parents, caches invalidate on removal/recreation, and rooted creation rejects escapes and symlinked storage. | `io::durable_dir::tests` covers nested creation, re-syncing unknown/recreated directories, outside-root requests, and symlink rejection. |
| `crates/core/src/io/location.rs` | Exact-size reads reject initial mismatch, short data, and post-read size drift; persistent handles survive unlink. | Five direct `io::location::tests` plus the storage WAL upload consumer test passed; details are recorded above. |
| `crates/core/src/io/mock.rs` | In-memory test filesystem preserves read/write, unlink, persistent-handle, and truncate semantics. | `io::mock::tests` covers write/read, removal, open handle after unlink, and zero extension through regular and persistent handles. |
| `crates/core/src/io/real.rs` | Host filesystem calls preserve exact positional reads, sanitized rooted paths, locks, atomic replacement, and required directory barriers. | `io::real::tests` covers EOF, path traversal/symlinks, lock contention and child-process lifetime, durable root creation, rename replacement, and error classes. |
| `crates/core/src/io/scoped_fs.rs` | Scoped filesystem views reject work after cancellation and transfer retained-handle ownership only at completion. | `io::scoped_fs::tests` covers cancelled mutations/reads, staged publication, retained handles, late result cancellation, and successful ownership transfer. |
| `crates/core/src/io/staging.rs` | Staged writes sync the temporary file, atomically rename, sync the parent, and clean temporary files when earlier publication steps fail. | `io::staging::tests` covers parent sync, sync failure, pre-rename failpoint cleanup, streamed writes, and symlinked-parent rejection. |
| `crates/core/src/io/stream.rs` | Streaming readers/writers preserve seek semantics and bound positional I/O across chunks while retaining filesystem error class. | `io::stream::tests` covers header patching, chunk bounds, sought offsets, unaddressable seeks, and error mapping. |
| `crates/core/src/io/subdirectory.rs` | Scoped paths remain inside the view and resolve valid host-root paths without escaping. | `io::subdirectory::tests` covers parent key addressing, traversal/absolute-path rejection, host-root resolution, and in-view rename. |
| `crates/core/src/io/traits.rs` | Shared filesystem errors and timeout classification remain stable across trait implementations. | `io::traits::tests` covers every internal filesystem error variant and expired-operation timeout classification; cross-backend behavior also runs through `io::conformance_tests` in test builds. |
| `crates/core/src/io/whole_file.rs` | Whole-file reads, durable copy data, and durable truncation preserve byte counts and propagate file-sync failures. | Existing read tests plus seven new CrashFs tests cover multi-chunk copy, create-new refusal, copy sync failure, truncation persistence/no-op boundaries, and sync errors before and after effect; details are recorded below. New directory-entry durability remains the caller's separate parent-sync responsibility. |
| `crates/core/src/telemetry/capture.rs` | Captured events work when a thread first reaches the capture without an active subscriber. | `telemetry::capture::tests::should_record_an_event_when_a_thread_without_a_subscriber_reaches_it_first`. |
| `crates/core/src/telemetry/config.rs` | Defaults, OTLP settings, independent feature flags, and invalid sample rates are validated. | `telemetry::config::tests` covers defaults, OTLP, flags, and zero/non-finite rate rejection. |
| `crates/core/src/telemetry/metrics.rs` | Counters saturate, snapshots remain coherent, disabled recording is inert, and recovery/strict-write rates are exposed. | `telemetry::metrics::tests` covers atomic recording, hit ratios, saturation, disabled metrics, recovery, strict conflict breakdown, and test-visible rates. |
| `crates/core/src/telemetry/mod.rs` | Global telemetry initialization is single-shot and only active when configured. | `telemetry::tests` covers disabled initialization and already-initialized errors. |
| `crates/core/src/telemetry/names.rs`, `otel.rs`, `propagation.rs` | Stable metric/reason names, caller links, bounded retention, retry identity, and host-owned instrumentation. | `crates/midge/tests/otel.rs` passed 22 feature-gated production-path tests for links, retries/requeue, bounded retention, concurrency, filtered subscribers, metric names, and stall values. Zero-sized no-OTel `CallerSpan` and every metric constant remain unqualified. |
| `crates/core/src/telemetry/recovery_progress.rs` | Only completed bounded work from the active recovery caller and phase earns progress. | `crates/midge/src/runtime/recovery_progress_tests.rs` passed 5 production-path cases plus one salvage failed-probe regression. Quantum/timer details remain outside the catalog completion contract. |
| `crates/core/src/telemetry/spans.rs` | Span numeric attributes saturate rather than wrap when the source value does not fit the exported type. | `telemetry::spans::tests::should_saturate_when_a_number_does_not_fit_the_exported_type`. |
| `crates/core/src/types.rs` | Wire tags and half-open range rendering remain stable for shared engine values. | `types::tests` covers unsupported entry-type tag preservation and half-open ranges; table and engine behavior is covered by their SST, transaction, and range-tombstone consumer suites. |

`crates/core/src/io/conformance_tests.rs`, `io/transient_read.rs`,
`simulation/{clock.rs,crash_fs.rs}`, and `simulation/crash_fs/tests.rs` are
test-only or `internal-testing` support. They are exercised by core unit tests
and durability/recovery tests but are not production module leaves. The
separate `common/write_rate/tests.rs` and `resource_budget/owners.rs` test
modules are listed with their owning production modules above.

### Completed slice: durable whole-file helpers

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/io/whole_file.rs` (`copy_durably`, `truncate_durably`) | Copy data is synced before return; the caller separately syncs a new directory entry. Truncation reports removed bytes, is a no-op at or above current length, and returns sync failures even when an after-effect failure means the truncation is already durable. Used by WAL salvage and recovery paths. | New CrashFs tests: `should_keep_durably_copied_bytes_after_power_loss_when_copy_spans_chunks`; `should_preserve_existing_destination_when_durable_copy_is_refused`; `should_return_sync_failure_when_durable_copy_cannot_sync_destination`; `should_keep_durable_truncation_after_power_loss`; `should_keep_file_unchanged_when_durable_truncation_does_not_shorten_it`; `should_return_sync_failure_when_durable_truncation_cannot_sync_file`; `should_report_error_when_durable_truncation_sync_fails_after_effect`. | Focused suite: 9 passed, including 7 new tests. No defect found within multi-chunk copy, create-new refusal, file-sync error propagation before/after effect, truncation persistence, and equal/longer no-op bounds. Generic read/write errors and empty-file copy remain outside this slice. |

### Jev checkpoints

- **Hypothesis:** selected whole-file I/O after the core crosswalk found that
  `copy_durably` and `truncate_durably` had no direct tests despite being used
  by WAL salvage and recovery.
- **Test design:** asked whether both helper paths warranted direct tests and
  whether CrashFs could establish durability at the real Fs boundary. Added
  before-effect sync failures for both helpers and a truncate after-effect
  sync failure; new copy-name durability remains a separate parent-sync step.
- **Result interpretation:** all seven new tests passed against unchanged
  production code. Jev accepted bounded no-defect evidence for the named
  scenarios and left generic read/write errors and empty copy unqualified.
- **Closure:** closed only the named copy, sync, truncate, and no-op scenarios.

### Verification

- `cargo test --locked -p cntryl-midge-core --lib io::whole_file::tests` — 9 passed.
- `cargo test --locked -p cntryl-midge-core --all-features --lib` — 284 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,482 compliant, 0 violations.

## Completed slice: bounded immutable read windows

| Production owner | Contract and production consumer | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/io/buffered_read.rs` (`BufferedReadFile`) | Bounded aligned read-ahead over a stable immutable source. Used by `crates/midge/src/runtime/cloud_startup/streaming_wal_fs.rs` during streamed WAL replay. | `buffered_read::tests::should_reuse_aligned_windows_when_reads_cross_window_boundaries`; `should_clip_reads_at_eof_without_requesting_empty_ranges`; `should_reject_short_immutable_ranges_as_corruption`; `should_preserve_provider_errors_when_filling_a_window`; `should_return_provider_error_when_a_later_window_fails`; `should_reject_zero_sized_windows`; `should_preserve_length_errors_when_opening`; `should_share_one_window_when_reads_arrive_concurrently`. | Focused result: 8 passed. No defect found within these helper scenarios. Remote provider transport behavior and the full `StreamingWalFs` consumer path were not newly qualified by this slice. |

### Jev checkpoints

- **Hypothesis:** chose direct `BufferedReadFile` behavior as the next slice because
  it lacked direct tests and is used on streamed WAL replay.
- **Test design:** identified a later-window provider error as the highest-value
  remaining case; added a test proving a request spanning a successful first
  window and failed second window returns the typed provider error.
- **Result interpretation:** accepted bounded no-defect evidence for the named
  scenarios and retained the consumer/provider qualification limit.
- **Closure:** accepted the slice for recording with that bounded scope.

### Verification

- Unchanged baseline: `cargo test --locked -p cntryl-midge-core io:: --lib` —
  74 passed.
- Focused backfill: `cargo test --locked -p cntryl-midge-core buffered_read::tests --lib`
  — 8 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed.

## Completed slice: TTL time helpers

| Production owner | Contract and production consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/common/time.rs` (`expiration_from_ttl`, `is_expired_at`, `ObservedClock`) | Persisted TTLs use absolute Unix milliseconds; expiration is inclusive at its timestamp; relative TTL conversion saturates; the observed process clock does not move backward. Consumers include WAL record construction, memtable/SST visibility, snapshots, and compaction. | `common::time::tests::should_leave_unset_or_zero_ttl_without_expiration`; `should_convert_positive_ttl_to_absolute_milliseconds`; `should_expire_value_at_the_exact_millisecond`; `should_saturate_ttl_conversion_when_seconds_overflow`; `should_saturate_expiration_when_commit_time_addition_overflows`; `should_keep_observed_wall_clock_from_moving_backwards`. | Direct helper result: 6 passed. Selected WAL, table SST, and Midge TTL consumers also passed; no defect found in the named scenarios. The full workspace and every TTL callsite were not rerun in this slice. |

### Jev checkpoints

- **Hypothesis:** selected `common/time.rs` because it had no local tests while
  serving WAL, table, snapshot, and compaction paths.
- **Test design:** accepted deterministic checks for exact expiry, unset and
  zero TTL, both saturation operations, and a source clock stepping backward
  before advancing again.
- **Result interpretation:** accepted bounded no-defect evidence for the helper
  and the selected consumers; every TTL callsite remains outside this slice.
- **Closure:** accepted the slice for recording with that scope.

### Verification

- Unchanged baseline: `cargo test --locked -p cntryl-midge-durability wal::types::tests --lib` — 10 passed.
- Focused backfill: `cargo test --locked -p cntryl-midge-core common::time::tests --lib` — 6 passed.
- Existing consumers: `cargo test --locked -p cntryl-midge-durability wal::types::tests --lib` — 10 passed; `cargo test --locked -p cntryl-midge-table should_preserve_tombstone_ttl_semantics_when_get_state_at_reads --lib` — 1 passed; `cargo test --locked -p cntryl-midge --test engine_api ttl` — 27 passed.
- Full core unit suite: `cargo test --locked -p cntryl-midge-core --lib` — 259 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,466 compliant, 0 violations.

## Completed slice: rate-limited SST reader

| Production owner | Contract and production consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/common/write_rate.rs` (`RateLimitedReader`) | Each source read is capped at 64 KiB. The shared limiter charges only bytes returned by the source; source errors preserve their I/O kind. Used by table SST output paths. | `common::write_rate::tests::should_bound_each_source_read_when_caller_buffer_is_larger`; `should_charge_only_bytes_returned_when_reader_reaches_eof`; `should_preserve_source_error_when_limiter_is_configured`; existing `should_release_slow_worker_promptly_when_hard_pressure_requires_progress`; table integration `sst::fs::factory_io::tests::write_rate::should_share_one_rate_schedule_across_background_sst_writers`. | Direct core tests: 4 passed. Table shared-writer schedule passed. No defect found in the named scenarios. A limiter-acquire error after a bounded read is not deterministically reachable with a positive validated rate on this runtime; its `io::Error` mapping remains untested. |

### Jev checkpoints

- **Hypothesis:** selected direct reader behavior because only limiter urgency had
  core coverage; the table writer test covered shared scheduling but not the
  generic `Read` adapter.
- **Test design:** accepted the 64 KiB cap, short-read/EOF accounting, and source
  error propagation matrix. Deterministic limiter-acquire failure was recorded
  as not applicable under the read cap and positive-rate configuration contract.
- **Result interpretation:** accepted bounded no-defect evidence and retained the
  untested acquire-error mapping as an explicit limit.
- **Closure:** accepted the slice with that boundary recorded.

### Verification

- Unchanged baselines: core urgency-release test — 1 passed; table shared-writer
  schedule — 1 passed.
- Focused backfill: `cargo test --locked -p cntryl-midge-core common::write_rate::tests --lib` — 4 passed.
- Full core unit suite: `cargo test --locked -p cntryl-midge-core --lib` — 262 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,469 compliant, 0 violations.

## Completed slice: concurrent resource-budget admission

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/common/resource_budget.rs` (`ResourceBudget::charge`, hierarchical reservation accounting) | A child admission also charges every parent. Concurrent sibling admissions must not exceed shared parent capacity; a parent refusal must unwind the child's provisional charge so the caller can retry after capacity is released. Resource budgets bound retained buffers and streaming work across engine subsystems. | New `common::resource_budget::hierarchy_tests::should_unwind_concurrent_sibling_admission_before_retrying`; existing hierarchy, shared-credit, resize/split, contention-provenance, and owner-accounting tests in `resource_budget.rs` and `resource_budget/owners.rs`. | Focused result: 1 passed. No defect found for two sibling children racing to admit 70 bytes against a 100-byte parent, rollback of the losing child's provisional charge, and retry after the winner releases capacity. Other hierarchy shapes and concurrent schedules remain bounded by their existing named tests. |

### Jev checkpoints

- **Hypothesis:** selected resource-budget ownership/release because its atomic
  child-to-parent accounting has high impact and existing sibling-refusal
  coverage was sequential.
- **Test design:** asked Jev to challenge a barrier-synchronized pair of 70-byte
  reservations under a 100-byte root. The test also checks losing-child
  rollback and a successful retry after releasing the winner.
- **Result interpretation:** the focused test passed against unchanged
  production code. Source inspection confirmed parent refusal rolls back the
  child's provisional charge. Jev accepted a bounded no-defect interpretation.
- **Closure:** closed only the concurrent sibling admission, rollback, and
  post-release retry scenario; broader ResourceBudget behavior remains scoped
  to its existing tests.

### Verification

- `cargo test --locked -p cntryl-midge-core --lib common::resource_budget::hierarchy_tests::should_unwind_concurrent_sibling_admission_before_retrying` — 1 passed.
- `cargo test --locked -p cntryl-midge-core --all-features --lib` — 277 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,475 compliant, 0 violations.

## Completed slice: exact-size filesystem locations

| Production owner | Contract and production consumer | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/core/src/io/location.rs` (`FsLocation`) | A size-pinned read rejects an initial mismatch, short data, or a size change across the read. A persistent handle owns read access after the name is unlinked. Storage WAL upload uses the exact-size path. | `io::location::tests::should_read_exact_bytes_when_source_size_matches`; `should_refuse_source_size_mismatch_before_reading`; `should_reject_short_read_when_initial_size_matches`; `should_reject_source_size_change_after_reading`; `should_keep_persistent_handle_readable_after_source_unlink`. | Focused result: 5 passed. Selected filesystem WAL upload test passed before and after. No defect found in these local filesystem and handle scenarios; remote provider transport and the full upload scheduler were not qualified by this slice. |

### Jev checkpoints

- **Hypothesis:** chose `FsLocation` because the size-pinned helper had no direct
  test despite being used by storage upload code.
- **Test design:** accepted MockFs tests for exact reads and persistent handles,
  plus a scripted test filesystem to exercise size mismatch, short data, and
  post-read size drift through the real helper.
- **Result interpretation:** accepted bounded no-defect evidence with the remote
  provider and scheduler boundary retained.
- **Closure:** accepted the slice for recording with that scope.

### Verification

- Unchanged baseline and post-change consumer: `cargo test --locked -p cntryl-midge-storage should_confirm_filesystem_wal_upload_when_range_identity_is_unchanged --lib` — 1 passed each time.
- Focused backfill: `cargo test --locked -p cntryl-midge-core io::location::tests --lib` — 5 passed.
- Full core unit suite: `cargo test --locked -p cntryl-midge-core --lib` — 267 passed.
- `cargo clippy --locked -p cntryl-midge-core --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,474 compliant, 0 violations.

## Mapped existing coverage: core telemetry

| Production owner | Contract and consumers | Existing behavioral tests | Disposition and scope |
| --- | --- | --- | --- |
| `crates/core/src/telemetry/recovery_progress.rs` (`WorkProgress`, `RecoveryReadObserver`, `observe_reads`) | PROG-1/PROG-2: only successful bounded work for the active caller earns progress; pending or failed I/O earns none. | `crates/midge/src/runtime/recovery_progress_tests.rs`: actual remote WAL replay, authoritative SST inventory, held/failed first I/O, journal replay, and caller-scope isolation; `crates/midge/src/runtime/cloud_startup/cloud_recovery/tests.rs::should_not_report_recovery_progress_when_salvage_retains_local_sst_after_failed_probe`. | Existing production-path evidence passed: 5 + 1. The WorkProgress quantum values and 500 ms partial-report timing are not separately asserted; those batching details are outside the catalog completion contract. |
| `crates/core/src/telemetry/propagation.rs` (`CallerSpan`, `CommitLinks`), `names.rs` (`StallReason`, metric strings), and `otel.rs` (instrument declarations) | OTel spans and metrics preserve caller relationships, bounded link retention, stable reason values, and host-owned meter behavior. | `crates/midge/tests/otel.rs`: 22 feature-gated tests, including links, deferred upload, retry/requeue, segment and retained-link bounds, concurrent seals, failure/no-op commits, filtered subscribers, metric names, and stall reason values. | Existing OTel production-path evidence passed: 22. The zero-sized no-otel CallerSpan behavior and every metric constant are not independently asserted. |
| `crates/core/src/telemetry/{capture.rs,config.rs,metrics.rs,mod.rs,spans.rs}` | Subscriber capture, configuration, metrics recording, global initialization, and error-span handling. | Core all-features unit tests under `telemetry::`, plus Midge OTel integration above. | Existing core unit evidence passed: 16. No new test was needed for this mapped slice. |

### Jev checkpoints

- **Hypothesis:** chose recovery progress and OTel propagation because those
  core modules had no local test module but carried PROG and caller-link rules.
- **Test design:** selected existing production-path suites that cover successful
  and failed work, caller ownership, bounded links, retries, and concurrency.
- **Result interpretation:** mapped the active regression suites to these owners;
  recorded batching and disabled-feature limits explicitly.
- **Closure:** accepted existing evidence for the named contracts without adding
  redundant core-local tests.

### Verification

- `cargo test --locked -p cntryl-midge --lib recovery_progress_tests` — 5 passed.
- `cargo test --locked -p cntryl-midge --lib should_not_report_recovery_progress_when_salvage_retains_local_sst_after_failed_probe` — 1 passed.
- `cargo test --locked -p cntryl-midge --features otel --test otel` — 22 passed.
- `cargo test --locked -p cntryl-midge-core --all-features --lib telemetry::` — 16 passed.

### Durability leaf-module crosswalk

The all-features durability unit suite passed 843 tests at this crosswalk
point. Rows list production source modules; test-only helpers and feature-gated
probes are called out afterward so they are not counted as production leaves.

| Production modules | Contract surface | Existing behavioral evidence and disposition |
| --- | --- | --- |
| `crates/durability/src/lib.rs`, `lease/mod.rs`, `metadata/mod.rs`, `wal/mod.rs`, `wal/fs/mod.rs`, `wal/format/mod.rs` | Crate recovery policy, subsystem wiring, re-exports, WAL name/key format, and ownership boundaries. | WAL module tests cover canonical local/cloud segment paths and ordering; subsystem behavior is exercised by the owning suites below. Re-export-only declarations need no separate state test. |
| `lease/clock.rs`, `lease/traits.rs`, `lease/handoff.rs` | Lease time, typed acquisition and authority errors, epoch validation, minimum-epoch acquisition, and handoff contracts. | `lease::traits` tests cover acquisition, validity, checksums, and stop notification; filesystem/cloud handoff suites exercise production stores. |
| `lease/cloud.rs`, `lease/cloud/provider.rs`, `lease/cloud/metadata_pointer.rs`, `lease/cloud/handoff.rs` | Provider lease CAS, ambiguous write readback, epoch fencing, authority marker and metadata-pointer transitions, renewal, startup deadlines, and cloud handoff. | `lease::cloud::tests` plus nested `metadata_pointer`, `concurrent_renewal`, renewal-budget, deadline, and handoff tests cover retry, ownership races, exact readback, and stale-epoch refusal. Native provider behavior remains qualified by separate storage/Midge suites. |
| `lease/filesystem.rs`, `lease/fs_leader_store.rs`, `lease/fs_leader_store/handoff.rs` | Durable local lease records, held native lock ownership, takeover and handoff, and cleanup across interrupted local state transitions. | `lease::filesystem::tests`, `lease::fs_leader_store::tests`, nested `group_tests`, `handoff`, and lock-init tests exercise the real filesystem-backed paths, stale records, lock contention, interrupted writes, and recovery. |
| `lease/heartbeat.rs`, `lease/scoped_leader_store.rs`, `lease/writer_effect_groups.rs` | Monotonic expiry, renewal races, scoped deadlines around leader-store I/O, and counted writer-effect roots/jobs under a continuously held native fence. | Heartbeat snapshot/expiry tests and `writer_effect_groups::tests` cover renewal, fencing, release, admission, transition ordering, and job lifetime. A direct `scoped_leader_store::tests` local-invariant test now covers release forwarding after startup-scope cancellation; startup and writer-group consumers exercise selected deadline and fencing behavior. |
| `metadata/accounted_fs.rs`, `metadata/accounting.rs` | Filesystem I/O ownership, issued/retained byte accounting, transfer conservation, bounded owner diagnostics, and late failed-payload cleanup. | `metadata::accounting::tests` and its `bounded`, `fs_oracle`, `fs_tests`, `integrity`, and `late_failed_payload` modules exercise real MockFs and accounting paths. `accounted_fs.rs` is covered through these wrappers and production metadata consumers. |
| `metadata/codec.rs`, `metadata/codec/framing.rs`, `metadata/codec/manifest_workspace.rs`, `metadata/codec/workspace.rs` | Stable metadata wire tags, bounded framing and decode, workspace reconstruction, and manifest compatibility. | `metadata::codec::tests` and `metadata::codec::manifest_workspace::tests` cover valid round trips, malformed lengths/tags, bounds, and complete manifest workspace reconstruction. |
| `metadata/files.rs`, `metadata/format.rs`, `metadata/key_bounds.rs` | Canonical persisted filenames, format-marker creation/validation, and safe encoded key bounds. | Direct `files`, `format`, and `key_bounds` tests cover canonical and malformed names, marker compatibility, and key-bound parsing; manifest and recovery tests exercise these contracts at persisted-file boundaries. |
| `metadata/cloud_manifest.rs`, `metadata/frontiers.rs` | Cloud manifest projection, canonical version-key/ordinal identity, object-count and byte limits, and per-family durable/visible frontier invariants. | Direct `cloud_manifest::tests` cover canonical version-key acceptance and rejection, ordinal endpoints, and malformed UUID/path cases. Lease publication and Midge chain/retention consumers enforce object-count and byte limits; frontier module tests cover monotone and family-scoped movement. |
| `metadata/intent.rs`, `metadata/intent_persistence.rs`, `metadata/intent_persistence/edits.rs`, `metadata/intent_persistence/edits/workspace.rs`, `metadata/intent_persistence/edits/workspace/append.rs` | Intent identities and state transitions, durable intent-log append, workspace staging, validation, rollback, and replay of interrupted edits. | Intent and intent-persistence unit suites, nested workspace tests, and `local_authority` tests cover successful and rejected transitions, crash boundaries, file identity, and recovery after interrupted append/publication. |
| `metadata/journal.rs`, `metadata/journal/publication.rs`, `metadata/journal/recovery.rs`, `metadata/journal/replay.rs` | Manifest-edit envelopes, journal sequence and checksums, durable append markers, replay, salvage, and torn-tail handling. | `metadata::journal::tests` and nested torn-page cases cover clean replay, truncation, corrupt versus torn records, sync failure, and page-loss schedules. Publication/recovery/replay helpers run through the actual journal entry point. |
| `metadata/local_authority.rs`, `metadata/manifest.rs`, `metadata/manifest/moves.rs`, `metadata/manifest/transitions.rs` | Selected local metadata head, manifest edits, SST identity and move/retirement rules, and candidate validation before publication. | `metadata::local_authority::tests`, `metadata::manifest::tests`, `moves::tests`, and delete tests cover stale authority, replay, edit ordering, identity conservation, move coverage, and refusal without retirement. `transitions.rs` is exercised through manifest apply/recovery suites. |
| `metadata/persistence.rs`, `metadata/store.rs` | Snapshot/journal checkpoint selection, strict versus salvage open, serialized append/checkpoint ordering, and preservation of deferred edits across concurrent save. | Persistence and store tests cover load/reopen, stale checkpoints, failures before/after rename, concurrent append/checkpoint schedules, authority loss, and recoverable journal prefixes. Midge recovery suites exercise these public production paths. |
| `wal/config.rs`, `wal/policy.rs`, `wal/types.rs`, `wal/traits.rs`, `wal/sequence.rs`, `wal/sequenced.rs`, `wal/replay.rs` | Batching limits and durability policy, WAL record shape and TTL, writer contracts, sequence monotonicity, sequenced submissions, and replay boundaries. | WAL types, sequence, sequenced, and replay tests cover wire operation kinds, invalid values, TTL records, monotone sequence assignment, submission ordering, and replay outcomes; writer and Midge consumer suites cover policy integration. |
| `wal/encoding.rs`, `wal/frame.rs`, `wal/format/segment.rs`, `wal/format/link.rs` | Record and transaction encoding, frame length/CRC, segment header/footer and digest, chain links, and bounded decoding. | Encoding, frame, segment, and link suites cover round trips, malformed/oversized frames, checksums, transaction batches, footer facts, and broken chain identities; `wal_encoding_allocations.rs` supplies test-only allocation evidence. |
| `wal/fs/factory_io.rs`, `wal/fs/writer_io.rs`, `wal/fs/writer_io/sequenced.rs`, `wal/fs/writer_runner.rs` | Filesystem writer lifecycle, queued append/sync ordering, writer-ticket admission, error/unknown-outcome classification, rollback, shutdown, and worker failure. | Factory, writer-I/O, sequenced-submission, writer-group, and writer-runner tests exercise queue order, held workers, retries, typed failure paths, durable rollback, panic/exit cleanup, and reopen behavior. |
| `wal/cloud_segment.rs`, `wal/cloud_catalog.rs`, `wal/cloud_catalog/allocation.rs`, `wal/publish.rs` | Sealed-byte validation and persisted facts, catalog identity/chain and next-ID allocation, upload acknowledgement state, and contiguous publication prefix. | Cloud-segment, catalog, allocation, and publish suites cover malformed/empty segments, transaction sequence summaries, allocation exhaustion, stale/conflicting entries, out-of-order uploads, withdrawal, and contiguous-prefix decisions. Midge cloud recovery and publication suites cover storage consumers. |
| `wal/ledger.rs`, `wal/ledger_store.rs` | Durable local WAL anchor, reservation/open/seal transitions, retirement and salvage floors, serialized ledger persistence, and checksum/integrity. | Ledger and ledger-store suites cover valid state transitions, unreachable snapshots, malformed edits, sequence/family frontier preservation, partial persistence, and reopen. |
| `wal/planner.rs`, `wal/recovery.rs`, `wal/recovery/streaming.rs`, `wal/recovery/streaming/frame_reader.rs` | Local/cloud catalog reconciliation, replay and salvage planning, streaming reads, corruption classification, writer-epoch fencing, and bounded frame handling. | Planner, recovery, streaming, and frame-reader suites cover gaps, stale epochs, malformed data, truncated tails, salvage decisions, streamed boundaries, and consistent classification across walkers; Midge startup/recovery suites qualify selected filesystem and cloud consumers. |
| `wal/append_completion.rs`, `wal/footer_completion.rs`, `wal/writer_authority.rs`, `wal/writer_effect.rs` | Pending append/footer receipt settlement, exact footer identity, request authority admission/activation, one-shot physical effects, and whether an error occurred before or after effect start. | Append/footer completion, writer-effect, and writer-authority direct backfill slices are documented below. Existing writer-group and Midge strict-write/cloud-footer suites qualify selected consumers. |

`metadata/checkpoint_policy_probe.rs` is only compiled with `internal-testing`
and is explicitly experimental; no engine publication path calls it.
`metadata/recovery_progress_fixture.rs`, `wal/recovery/fixture.rs`, nested
`tests.rs`/`*_tests.rs`, and `crates/durability/tests/wal_encoding_allocations.rs`
are test fixtures or test-only evidence, not production module leaves.

## Completed slice: WAL append and footer receipts

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/durability/src/wal/append_completion.rs` (`WalPendingAppend`) | A pending append remains pending until its receipt arrives; completion is one-shot; a disconnected writer returns its configured failure; acknowledgement failure is reported as an unknown write outcome. Midge uses this path for strict writes and cloud WAL append receipts. | `should_acknowledge_matching_append_once_after_receipt_arrives`; `should_return_writer_failure_once_when_append_receipt_channel_disconnects`; `should_classify_append_acknowledgement_failure_as_unknown`. | 3 direct tests passed. No defect found in the named receipt, disconnect, settlement, or acknowledgement-error scenarios. |
| `crates/durability/src/wal/footer_completion.rs` (`WalPendingFooter`) | A pending footer stays pending until the exact expected receipt arrives; mismatched identity is rejected; disconnect returns the configured writer failure; terminal outcomes settle once. Midge uses this path while syncing cloud WAL footers and fencing failed seals. | `should_keep_footer_pending_until_matching_receipt_arrives`; `should_reject_mismatched_footer_receipt`; `should_return_writer_failure_once_when_footer_receipt_channel_disconnects`. | 3 direct tests passed. No defect found in the named receipt identity, disconnect, or settlement scenarios. |

### Jev checkpoints

- **Hypothesis:** Jev selected append receipt completion as the next useful WAL
  state boundary (0.93 confidence; 0.95 probability). The broader possible gap
  was weak (0.52), so the slice remained bounded to the append/footer adapters.
- **Test design:** Jev selected four direct scenario areas (0.92 probability;
  0.83 distinctness): pending-to-matching receipt, disconnect, acknowledgement
  failure, and footer identity mismatch. The six tests exercise each applicable
  case and one-shot settlement.
- **Result interpretation:** all tests passed without production changes. Jev
  rated the bounded no-defect interpretation at 0.91; it did not support adding
  another local state scenario in this slice (0.23 probability).
- **Closure:** Jev accepted closure for these named transitions and selected
  Midge consumers (0.93). This does not close the rest of WAL, lease, metadata,
  or all runtime/provider interleavings.

### Verification

- `cargo test --locked -p cntryl-midge-durability --lib wal::append_completion::tests` — 3 passed.
- `cargo test --locked -p cntryl-midge-durability --lib wal::footer_completion::tests` — 3 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib` — 826 passed.
- Failpoints-enabled Midge consumers — 1 passed each: `should_settle_strict_write_when_writer_exits_without_receipt`; `should_service_independent_requests_when_cloud_append_receipt_is_held`; `should_fence_after_cloud_append_completion_reports_unknown_outcome`; `should_cancel_cloud_footer_when_lease_is_lost_after_prefix_sync`; `should_fence_cloud_seal_when_footer_transition_fails_after_async_sync`.
- `cargo clippy --locked -p cntryl-midge-durability --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,488 compliant, 0 violations.

## Completed slice: writer-effect helper

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/durability/src/wal/writer_effect.rs` (`with_writer_effect`) | The authority callback may run a physical effect at most once. A refusal before the effect is distinguishable from authority failure after the effect; a successful authority that skips the callback is rejected. WAL writer, WAL history, metadata store, and Midge recovery use this helper to preserve effect-start classification. | `should_preserve_authority_refusal_without_running_effect`; `should_mark_effect_started_when_authority_fails_after_effect`; `should_run_effect_once_when_authority_invokes_callback_repeatedly`; `should_reject_successful_authority_without_effect_callback`; `should_mark_started_for_none_result_before_authority_failure`. | 5 direct tests passed. No defect found in the named callback, error-classification, and one-shot scenarios. Panic behavior and broader coordinator/runtime interleavings remain outside this slice. |

### Jev checkpoints

- **Hypothesis:** Jev selected the direct `with_writer_effect` helper matrix over
  broader writer-authority admission (0.99 confidence; 0.99 probability).
- **Test design:** Jev first weakly recommended adding a scenario (0.32
  confidence); a focused follow-up selected the reachable `T = Option<U>` case
  (0.81): an effect returning `None` still counts as started before authority
  fails. The five tests also cover pre-effect refusal, post-effect failure,
  repeated callback, and skipped callback.
- **Unchanged baseline:** existing WAL writer-group consumers passed before the
  patch: 12 durability tests and 3 Midge writer-group tests. There was no direct
  `writer_effect.rs` test module.
- **Result interpretation:** all five helper tests passed with production code
  unchanged. Jev accepted a bounded no-defect interpretation at 0.94; no
  additional contract scenario was selected (0.03 probability).
- **Closure:** Jev accepted closure for the five named behaviors (0.91), with
  panic handling and broader runtime/coordinator schedules explicitly excluded.

### Verification

- `cargo test --locked -p cntryl-midge-durability --lib wal::writer_effect::tests` — 5 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib` — 831 passed.
- `cargo test --locked -p cntryl-midge-durability --lib wal::fs::writer_io::tests::writer_groups` — 12 passed before the backfill.
- `cargo test --locked -p cntryl-midge --lib runtime::actors::wal::tests::writer_groups` — 3 passed before the backfill.
- `cargo clippy --locked -p cntryl-midge-durability --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,493 compliant, 0 violations.

## Completed slice: WAL writer authority

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/durability/src/wal/writer_authority.rs` (`PendingWriterEffect`, `ActiveRequestEffect`) | Admission either starts a native group, reserves in the caller's explicit group, or uses no group; explicit groups require native group capability. Activation consumes any ticket, and execution dispatches to native, legacy, or direct authority paths. Authority batching identity follows shared `Arc` identity. Writer I/O and strict Midge WAL writes consume these paths. | `should_run_effect_directly_when_authority_and_group_are_absent`; `should_dispatch_effect_through_legacy_authority_without_a_native_group`; `should_run_native_effect_with_an_automatically_created_group`; `should_reserve_in_explicit_group_without_creating_another_native_root`; `should_reject_explicit_group_when_authority_has_no_native_group_capability`; `should_compare_pending_authorities_by_shared_identity`. | 6 direct local-invariant tests passed with production code unchanged. No defect found for these admission, dispatch, activation, and identity scenarios. Broader coordinator/runtime interleavings and failure timings remain open. |

### Jev checkpoints

- **Hypothesis:** Jev selected `writer_authority.rs` for the next direct slice
  (0.96 confidence; 0.97 probability), over broader scoped-store and cloud
  manifest targets.
- **Test design:** Jev's first design signal for an additional scenario was
  weak (`add`, 0.43 confidence; 0.57 probability). A focused follow-up asked
  whether a native authority with a caller-supplied group must reserve in that
  group without creating a separate root; Jev judged that scenario meaningful
  (0.91). Source inspection then bounded the six tests to the no-authority,
  legacy, native-created-group, explicit-group, unsupported-group, and identity
  branches. The tests call the production admission and active-effect methods;
  native cases use `FsLeaderStore` over `MockFs`.
- **Unchanged baseline:** before this backfill,
  `cargo test --locked -p cntryl-midge-durability --lib wal::fs::writer_io::tests::writer_groups`
  passed 12 tests, and
  `cargo test --locked -p cntryl-midge --lib runtime::actors::wal::tests::writer_groups`
  passed 3 tests.
- **Result interpretation:** Jev was asked which conclusion passing tests with
  unchanged production code support. It chose `bounded_no_defect` (1.0
  confidence and probability) over a demonstrated defect or a module-wide
  correctness claim. No production defect was reproduced.
- **Closure:** Jev chose `close_bounded` (0.94 confidence; 0.96 probability):
  close the six named scenarios only, leaving broader interleavings and failure
  timing open.

### Verification

- `cargo test --locked -p cntryl-midge-durability --lib wal::writer_authority::tests` — 6 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib` — 837 passed.
- `cargo test --locked -p cntryl-midge-durability --lib wal::fs::writer_io::tests::writer_groups` — 12 passed before the backfill.
- `cargo test --locked -p cntryl-midge --lib runtime::actors::wal::tests::writer_groups` — 3 passed before the backfill.
- `cargo clippy --locked -p cntryl-midge-durability --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,499 compliant, 0 violations.

## Completed slice: cloud-manifest version keys

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/durability/src/metadata/cloud_manifest.rs` (`validate_key`) | A manifest version key must use the exact zero-padded ordinal prefix and one canonical UUID operation identity. Lease publication, Midge metadata-chain reads, and metadata retention use this validator. | `should_accept_canonical_key_for_matching_ordinal`; `should_accept_canonical_keys_at_ordinal_range_endpoints`; `should_reject_canonical_key_when_requested_ordinal_differs`; `should_reject_malformed_ordinal_prefixes`; `should_reject_parseable_noncanonical_uuid_spelling`; `should_reject_empty_or_nested_operation_identity`. | 6 direct local-invariant tests passed. No defect found in the named key, ordinal, UUID, and malformed-path scenarios. Object-count/byte-limit behavior remains covered by consumer suites and outside this helper's direct slice. |

### Jev checkpoints

- **Hypothesis:** Jev selected `metadata/cloud_manifest.rs` over startup-scoped
  leader-store behavior (0.92 confidence; 0.95 probability).
- **Test design:** Jev accepted a direct matrix for canonical success, wrong or
  malformed ordinal prefixes, parseable noncanonical UUID spelling, and empty
  or nested operation identity (0.79 confidence; 0.86 probability). A focused
  follow-up recommended adding ordinal `0` and `u64::MAX` success boundaries
  (0.98 confidence; 0.99 probability). The final six tests assert the
  `MidgeError::Corruption` failure contract for each invalid case. A final
  branch review found no additional local `validate_key` behavior scenario
  (0.99 confidence; 0.99 probability).
- **Unchanged baseline:** the durability cloud-lease suite passed 95 tests, and
  the existing Midge metadata-chain suite passed 6 tests before the direct
  backfill.
- **Result interpretation:** Jev selected bounded no-defect (0.97 confidence;
  0.98 probability) over demonstrated defect or module-wide proof. No
  production defect was reproduced.
- **Closure:** Jev accepted closure for the exact key-validation branches above
  and left caller-level object-count/byte limits and broader cloud publication
  or retention integration outside this slice.

### Verification

- `cargo test --locked -p cntryl-midge-durability --lib metadata::cloud_manifest::tests` — 6 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib` — 843 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib lease::cloud::tests` — 95 passed before the backfill.
- `cargo test --locked -p cntryl-midge --lib runtime::hybrid_persistence::metadata_chain` — 6 passed before the backfill.
- `cargo clippy --locked -p cntryl-midge-durability --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` — passed; `cntryl-tools validate-tests` — 5,505 compliant, 0 violations.

## Completed slice: scoped leader-store release cleanup

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/durability/src/lease/scoped_leader_store.rs` (`StartupLeaderStore::release_leadership`) | Startup-scoped authority checks must not gate release cleanup after the startup `DeadlineScope` is canceled. Release must reach the original store with the caller's exact holder and epoch. | `should_forward_release_after_startup_scope_is_cancelled` uses an inner test store that records the release arguments and returns success. | 1 direct local-invariant test passed. No defect found in release forwarding after scope cancellation for the captured holder/epoch. It does not assert a backend lease-state transition; backend release behavior remains covered by its own store suites. `renew_leadership` and `release_leadership_within` are separate entry points outside this test's conclusion. |

### Jev checkpoints

- **Hypothesis:** Jev initially preferred documenting consumer coverage over a
  new scoped-store test (0.67 confidence; 0.78 probability). A focused
  follow-up selected release after startup-scope cancellation as an uncovered
  cleanup scenario (0.79 confidence; 0.86 probability).
- **Test design:** the first proposed fixture used `FsLeaderStore`; Jev rated
  that proposal sound (0.83 confidence; 0.89 probability), but the unchanged
  focused run showed that filesystem storage inherits the trait's default
  unsupported release implementation. That was a fixture mismatch, not a
  product failure. The test was changed to a minimal inner store with an
  observable release implementation. Jev initially called the corrected test
  weak; after clarifying that a startup-scope gate would reject before the
  recorded call, it accepted the test as local-invariant coverage (1.0) and
  bounded the conclusion to exact-argument release forwarding (0.97).
- **Result interpretation:** the corrected focused test and full durability
  suite passed without production changes. Jev selected bounded no-defect at
  1.0 confidence and probability. The first failed run is excluded from product
  defect evidence because its backend did not implement release.
- **Closure:** Jev recommended closing release-after-cancellation only (0.91
  confidence; 0.94 probability). Renewal, timed release, backend state
  transitions, and other startup-scope operations remain outside this slice.

### Verification

- `cargo test --locked -p cntryl-midge-durability --all-features --lib lease::scoped_leader_store::tests` — 1 passed.
- `cargo test --locked -p cntryl-midge-durability --all-features --lib` — 844 passed.
- `cargo clippy --locked -p cntryl-midge-durability --all-targets --all-features -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --check` and `git diff --check` — passed; `cntryl-tools validate-tests` — 5,506 compliant, 0 violations.

## Completed slice: SST trie varint overflow

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/table/src/sst/trie/encoding.rs` (`decode_varint`, `TrieReader::new`) | A persisted trie varint that exceeds `u64` must be rejected as corruption. The trie is a lookup hint and an absent block hint falls back to the full sparse index; accepting malformed accelerator bytes still violates decoder and SST verification integrity. | `should_reject_overflowing_tenth_varint_byte_when_opening_trie` constructs one root with `block_id` bytes `[0x80; 9] + [0x02]` and requires `TrieReader::new` to return `MidgeError::Corruption`. `should_reject_tenth_varint_bytes_above_u64_limit` covers all terminating tenth bytes `0x02..=0x7f`; `should_accept_maximum_u64_varint` preserves the valid upper boundary. | Confirmed P2 defect filed as [#1428](https://github.com/cntryl/midge/issues/1428), fixed locally. The unchanged-baseline production reader returned `Ok` for the malformed trie; the corrected decoder rejects it. No data-loss behavior was observed because readers fall back to the complete sparse index. |

### Jev checkpoints

- **Hypothesis:** Jev rated tenth-byte varint overflow a credible parser defect
  (0.91 confidence; 0.94 probability). Before the consumer trace, it suggested
  P1; the full-index fallback narrowed impact. Jev then selected an integrity
  validation defect (0.92 confidence; 0.95 probability) at P2 (0.97; 0.98).
- **Test design:** the unchanged-baseline test reaches block-ID decoding through
  `TrieReader::new`. Jev first had a weak, low-confidence preference between a
  generic corruption assertion and a stronger claim; a focused follow-up
  selected the typed `MidgeError::Corruption` contract (0.86; 0.91). It
  recommended one malformed tenth-byte case alongside existing truncation and
  maximum-value coverage (1.0 probability).
- **Unchanged baseline:** the existing trie suite passed 105 tests. The new
  regression then failed against unchanged production code with
  `expected overflowing varint to be corruption, got Ok`.
- **Fix challenge:** Jev judged the bit-63 payload mask sound (0.97 confidence;
  0.98 probability). It initially gave a weak signal about additional
  scenarios (0.19 confidence); a focused follow-up kept noncanonical in-range
  varints out of scope because the format does not document a canonicality
  requirement and their decoded values are unchanged (0.89; 0.93).
- **Result interpretation and closure:** Jev confirmed the integrity defect and
  P2 priority after the observed baseline failure (1.0; P2 0.98 confidence,
  0.99 probability). It accepted closure for tenth-byte overflow only (1.0)
  and release readiness for an issue-linked PR (0.94 confidence; 0.96
  probability). This does not establish general varint canonicality or all SST
  integrity behavior.

### Verification

- Unchanged baseline: `cargo test --locked -p cntryl-midge-table --all-features --lib sst::trie` — 105 passed before adding the regression.
- `cargo test --locked -p cntryl-midge-table --all-features --lib sst::trie::encoding::tests` — 24 passed.
- `cargo test --locked -p cntryl-midge-table --all-features --lib sst::trie` — 108 passed.
- `cargo test --locked -p cntryl-midge-table --all-features --lib` — 627 passed.
- `cargo clippy --locked -p cntryl-midge-table --all-targets --all-features -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --check` and `git diff --check` — passed; `cntryl-tools validate-tests` — 5,509 compliant, 0 violations.

## Completed slice: SST trie lower-bound seek

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/table/src/sst/trie/reader.rs` (`TrieReader::seek_next`) | Return the block ID for the smallest stored key greater than or equal to a query. The SST block-index consumer checks nearby sparse-index keys and falls back to the full index when the trie result cannot safely bound the search. | `should_seek_next_as_first_stored_key_at_or_after_query` builds and opens a real trie, then compares `seek_next` against a sorted linear oracle. The stored set includes all 125 three-byte keys over `[00, 01, 7f, 80, ff]` plus three selected prefix keys. It checks the empty query and all 2,800 nonempty byte strings of lengths 1–4 over `[00, 01, 02, 7f, 80, fe, ff]`. | No defect found in the enumerated lower-bound scenarios: exact keys, stored-key prefixes, compressed-key divergence, gaps between edge bytes, ancestor sibling backtracking, and exhaustion after the greatest key. Arbitrary key/query bytes and the separate sparse-index consumer integration remain outside this slice. |

### Jev checkpoints

- **Hypothesis:** Jev selected a deterministic reference-oracle test over
  additional hand-picked cases or relying only on consumer fallback coverage
  (confidence 1.0).
- **Test design:** Jev selected the bounded oracle design at confidence 1.0.
  The stored keys were then narrowed to fixed three-byte keys plus selected
  prefixes so the built trie includes compressed key deltas; the query set
  includes boundary and gap bytes, empty input, and one byte beyond stored-key
  length.
- **Unchanged baseline:** the focused test passed against unchanged production
  code (1 passed). Source inspection confirms the production consumer validates
  sparse-index brackets and falls back to a full-index search, but that
  integration is not newly exercised here.
- **Result interpretation:** Jev selected bounded no-defect for the enumerated
  matrix (0.98 confidence; 0.99 probability), with arbitrary byte strings and
  full SST consumer integration left unqualified.
- **Closure:** Jev accepted closing the named reader scenarios only (confidence
  1.0); longer queries and consumer integration remain outside this slice.

### Verification

- `cargo test --locked -p cntryl-midge-table --all-features --lib sst::trie::reader::tests::should_seek_next_as_first_stored_key_at_or_after_query -- --nocapture` — 1 passed against unchanged production code.
- `cargo test --locked -p cntryl-midge-table --all-features --lib` — 628 passed.
- `cargo clippy --locked -p cntryl-midge-table --all-targets --all-features -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check`, `git diff --check`, and `cntryl-tools validate-tests` — passed; 5,510 compliant tests, 0 violations.

## Completed slice: BloomWriter false-positive target sizing

| Production owner | Contract and consumers | Behavioral tests | Result and scope |
| --- | --- | --- | --- |
| `crates/table/src/sst/bloom/writer.rs` (`BloomWriter::new`, `calculate_bit_size`) | Caller-supplied false-positive targets are finite probabilities in `(0, 1]`. Invalid values must be rejected before sizing or allocation, including when the estimated key count is zero. The valid `p=1.0` boundary produces the minimum structurally valid filter. | `should_reject_invalid_false_positive_targets_before_size_allocation` checks zero, negative, greater-than-one, NaN, and both infinities through the sizing helper. `should_reject_invalid_false_positive_target_for_empty_filter` exercises the public constructor with each invalid target and zero estimated keys. `should_reject_zero_false_positive_target_before_nonempty_allocation` checks fail-fast at the public constructor without allowing the old enormous allocation. `should_use_minimum_size_when_false_positive_target_is_one` checks the 64-bit lower bound, while `should_accept_one_false_positive_target_with_minimum_filter_size` checks the public 8-byte result. `should_size_smallest_positive_false_positive_target_without_overflow` covers the smallest positive finite `f64` at a one-key estimate. | The unchanged-baseline invalid-target regressions failed: both tests failed while production code still accepted invalid values. The `p=1.0` helper regression returned `usize::MAX` instead of 64; the constructor path was observed trying to allocate 2,305,843,009,213,693,952 bytes. The fix rejects invalid targets before the empty-estimate shortcut and maps the valid negative-zero result at `p=1.0` to 64 bits. No API signature changed. The slice closes these target boundaries only; arbitrary estimates and 32-bit allocation limits are not qualified here. |

### Jev checkpoints

- **Hypothesis:** Jev initially selected “needs contract” (0.53 confidence;
  0.69 probability). Source inspection established a finite `(0, 1]` domain for
  this probability target. It then judged the safe fail-fast test design sound
  (0.76 confidence; 0.84 probability).
- **Test design:** the public `new(0, NaN)` case safely failed on unchanged
  production code because the empty-estimate shortcut accepted invalid input.
  The sizing-helper matrix established that invalid non-empty targets map to
  `usize::MAX` without attempting allocation. The `p=1.0` helper case exposed
  the separate negative-zero conversion in the same sizing path.
- **Result interpretation:** Jev accepted invalid-rate and `p=1.0` behavior as
  one defect (0.83 confidence; 0.89 probability). It flagged a possible
  smallest-positive-rate gap (0.64 confidence; 0.76 probability), so the
  production constructor was tested with `f64::from_bits(1)` and one estimated
  key; the filter stayed within the expected small size range. The follow-up
  leaned toward closure after package tests (0.38 confidence; 0.59
  probability). These judgments guided the matrix; executable behavior and
  source inspection establish the result.
- **Closure:** invalid finite and non-finite boundaries, the empty-estimate
  ordering, `p=1.0`, and the smallest positive finite target are covered. This
  does not establish memory feasibility for arbitrarily large estimates.

### Verification

- Unchanged baseline: `cargo test --locked -p cntryl-midge-table --lib should_reject_invalid_false_positive_target` — 0 passed, 2 failed as expected.
- `cargo test --locked -p cntryl-midge-table --lib sst::bloom::writer::tests -- --test-threads=1` — 29 passed.
- `cargo test --locked -p cntryl-midge-table --lib should_size_smallest_positive_false_positive_target_without_overflow` — 1 passed.
- `cargo test --locked -p cntryl-midge-table --all-features --lib` — 634 passed.
- `cargo clippy --locked -p cntryl-midge-table --all-features --lib --tests -- -D warnings -D clippy::pedantic` — passed.
- `cargo fmt --all --check` and `git diff --check` — passed; `cntryl-tools validate-tests` — 5,515 compliant, 0 violations.

The whole-workspace walk remains open until every production source module has
a leaf-level contract/owner/test disposition and every applicable scenario class
has local test evidence or a recorded reason it does not apply.
