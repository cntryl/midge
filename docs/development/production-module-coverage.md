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
`4d01161feb71408b59fbfee6d3f84a377558abe2`. `cargo test --locked --workspace`
passed on `e65874fb`. The five source trees contain 672 Rust files in total, including
test-only modules and support files; this raw count is not a production-module
count.

The 65-item catalog remains the starting index for cross-cutting contracts.
The source areas below are the current crate ownership roots. A `Pending` row
means its leaf modules and behavioral boundaries have not yet been walked; the
presence of an existing test suite alone does not close that row. Each completed
slice records its actual owner path, focused command, Jev checkpoint decisions,
result scope, and any unqualified consumer boundary.

| Crate and source ownership roots | Catalog contract index | Existing behavioral test entry points | Status |
| --- | --- | --- | --- |
| Core: `crates/core/src/{cloud_layout.rs,codec.rs,common/,failpoints.rs,io/,telemetry/,types.rs}` | `FORMAT-*`, `RES-*`, `PROG-*`, plus filesystem and codec contracts not yet represented by a dedicated catalog ID | `crates/core/src/**/tests.rs`, `crates/core/src/io/conformance_tests.rs`, `crates/core/tests/compression_compatibility.rs`, and production consumers in the other crates | In progress: direct slices for `io/buffered_read.rs`, `io/location.rs`, `common/time.rs`, `common/write_rate.rs`, and concurrent admission in `common/resource_budget.rs`; existing production-path evidence mapped for `telemetry/{names,otel,propagation,recovery_progress}`; remaining core modules pending |
| Durability: `crates/durability/src/{lease/,metadata/,wal/}` | `AUTH-*`, `WAL-*`, `CLOUD-*`, `SST-8`, `SST-9`, `ACCT-*`, `PROG-*`, `FORMAT-*` | `crates/durability/src/**/tests.rs`, `crates/durability/tests/`, and Midge recovery/authority suites | Pending |
| Table: `crates/table/src/{memtable/,sst/}` | `SST-1`–`SST-7`, `SST-10`, `TX-*`, `FORMAT-*`, `RES-*` | `crates/table/src/**/tests.rs`, `crates/table/tests/block_cache_lifecycle.rs`, and Midge SST/transaction suites | Pending |
| Storage: `crates/storage/src/{cloud/,config/,filesystem/,hybrid/,inventory.rs,object_store.rs,providers/,remote_block_cache.rs,remote_sst.rs,simulated.rs,retained_callback.rs,write_receipt.rs}` | `CLOUD-*`, `AUTH-*`, `RES-*`, `PROG-*`, `ACCT-*` | `crates/storage/src/**/tests.rs`, `crates/storage/src/backend_contract_tests.rs`, and Midge cloud/provider qualification suites | Pending |
| Midge: `crates/midge/src/{bin/,compaction/,config/,diagnostics.rs,engine/,interfaces/,runtime/,otel.rs}` | `AUTH-*`, `TX-*`, `WAL-*`, `SST-*`, `CLOUD-*`, `LIFE-*`, `BACKUP-*`, `RES-*`, `PROG-*`, `ACCT-*`, `FORMAT-*` | `crates/midge/src/**/tests.rs` and `crates/midge/tests/` | Pending |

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

The whole-workspace walk remains open until every production source module has
a leaf-level contract/owner/test disposition and every applicable scenario class
has local test evidence or a recorded reason it does not apply.
