# Production Module Test Backfill Map

This rolling map records current workspace source ownership and behavioral test
backfill progress for the approved Jev-guided plan. It is separate from
[invariant-evidence.md](invariant-evidence.md), whose exact
source references remain frozen to its recorded historical revision.

## Baseline and method

The initial clean `main` baseline for this walk was
`ccb99358664423b97f4e0966eeefbbdd06e6d9c7`. The first SST-name slice merged as
`e65874fb3eec6d92a7ce4fb4b91df1a185f4665c`. The buffered-read slice merged as
`dee40d43312f02cddbbfeb72936fe282c2ee1b37`, the current base for this rolling
crosswalk. `cargo test --locked --workspace` passed on `e65874fb`. The five
source trees contain 672 Rust files in total, including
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
| Core: `crates/core/src/{cloud_layout.rs,codec.rs,common/,failpoints.rs,io/,telemetry/,types.rs}` | `FORMAT-*`, `RES-*`, `PROG-*`, plus filesystem and codec contracts not yet represented by a dedicated catalog ID | `crates/core/src/**/tests.rs`, `crates/core/src/io/conformance_tests.rs`, `crates/core/tests/compression_compatibility.rs`, and production consumers in the other crates | In progress: `io/buffered_read.rs` and `common/time.rs` complete for their named scenarios; other core modules pending |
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

The whole-workspace walk remains open until every production source module has
a leaf-level contract/owner/test disposition and every applicable scenario class
has local test evidence or a recorded reason it does not apply.
