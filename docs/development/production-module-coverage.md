# Production Module Test Backfill Map

This rolling map records current workspace source ownership and behavioral test
backfill progress for the approved Jev-guided plan. It is separate from
[invariant-evidence.md](invariant-evidence.md), whose exact
source references remain frozen to its recorded historical revision.

## Baseline and method

The initial clean `main` baseline for this walk was
`ccb99358664423b97f4e0966eeefbbdd06e6d9c7`. The first SST-name slice merged as
`e65874fb3eec6d92a7ce4fb4b91df1a185f4665c`; that revision is the current base
for this rolling crosswalk. `cargo test --locked --workspace` passed on that
base. The five source trees contain 672 Rust files in total, including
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
| Core: `crates/core/src/{cloud_layout.rs,codec.rs,common/,failpoints.rs,io/,telemetry/,types.rs}` | `FORMAT-*`, `RES-*`, `PROG-*`, plus filesystem and codec contracts not yet represented by a dedicated catalog ID | `crates/core/src/**/tests.rs`, `crates/core/src/io/conformance_tests.rs`, `crates/core/tests/compression_compatibility.rs`, and production consumers in the other crates | In progress: `io/buffered_read.rs` complete for the named scenarios below; other core modules pending |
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

The whole-workspace walk remains open until every production source module has
a leaf-level contract/owner/test disposition and every applicable scenario class
has local test evidence or a recorded reason it does not apply.
