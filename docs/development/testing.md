# Testing

Engine tests live in `crates/midge/src/` and `crates/midge/tests/`. Every
workspace crate keeps its own tests alongside its implementation.

## Running Tests

```bash
cargo test --locked --workspace
```

Select an integration target with `--test` and narrow it by module or behavior.

```bash
cargo test --locked -p cntryl-midge --test durability -- durability_recovery
cargo test --locked -p cntryl-midge --test api_contracts -- config_api::
cargo test --locked -p cntryl-midge --test transactions -- transaction_spill
cargo test --locked -p cntryl-midge --test storage_layer -- storage_verification::
cargo test --locked -p cntryl-midge --test verification_cli
cargo test --locked -p cntryl-midge-core --test compression_compatibility
cargo test --locked -p cntryl-midge-table --test block_cache_lifecycle
cargo test --locked -p cntryl-midge-durability --test wal_encoding_allocations
```

Run the trust-critical smoke suite:

```bash
cargo test --locked -p cntryl-midge --test fault_injection --features failpoints -- --test-threads=1 external_adopter_smoke
```

Validate naming and AAA structure:

```bash
cntryl-tools validate-tests
```

Model-check and interpret the lock-free skiplist (#931). All three runs are
part of the local gate for changes under `crates/table/src/memtable/`:

```bash
# Every interleaving of the loom models, with the skiplist's atomics swapped
# for loom's. Only the models run: ordinary tests build lists outside a model.
# The separate target directory keeps the cfg from rebuilding the normal one.
RUSTFLAGS="--cfg midge_loom" cargo test --locked -p cntryl-midge-table --lib --release --target-dir target/loom \
  memtable::skiplist::loom_tests

# The models are compiled only under the cfg, so lint them the same way.
RUSTFLAGS="--cfg midge_loom" cargo clippy --locked -p cntryl-midge-table --lib --tests --release --target-dir target/loom \
  -- -D warnings -D clippy::pedantic

# The skiplist unit tests under miri (nightly toolchain with the miri component).
# Isolation is off because proptest looks up the working directory.
# The case count bounds the interpreted run.
MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=16 \
  cargo +nightly miri test --locked -p cntryl-midge-table --lib --no-default-features memtable::skiplist

# Deeper, about three minutes: the same tests under four scheduler seeds, so
# the threaded tests take different interleavings.
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-many-seeds=0..4" PROPTEST_CASES=16 \
  cargo +nightly miri test --locked -p cntryl-midge-table --lib --no-default-features memtable::skiplist::tests
```

The cfg is crate-specific because dependencies such as tokio react to a global
`cfg(loom)` by removing APIs other dependencies need. Loom tracks causality
only through its own atomics, so the models prove the protocol (no lost
update, every link present and ordered, every lost race reclaimed) and not the
memory ordering of the plain payload fields each publication hands over; miri's
data-race detector covers that for the schedules it runs.

Run the repository and packaging qualification gates:

```bash
cargo test --locked --workspace --all-features --doc
cargo check --locked -p cntryl-midge --example documented_quick_start --all-features
cargo machete
cargo package --workspace --locked
docker compose up -d sqrzl
docker build --network=host --file Dockerfile.tests --tag midge-tests:local .
cargo test --locked -p cntryl-midge-storage --lib --features sqrzl-tests \
  providers::qualification -- --test-threads=1
cargo test --locked -p cntryl-midge --test cloud_provider_engine_qualification \
  --features sqrzl-tests,failpoints -- --test-threads=1
```

Pull requests into `main` run `ci.yml` on Ubuntu. It validates test conventions,
formatting, strict Clippy, and compilation. Workspace tests run on native Linux
amd64 and arm64. The `fault_injection` target runs separately on both
architectures, with one test thread because failpoints are process-global.
CI also runs on pushes to `main`, nightly, and by manual dispatch. Unresolved
regression tests remain active and failing; tests must not use ignore attributes.

`qualification-cloud.yml` runs the all-feature suite against a Sqrzl service. It covers
provider contracts, engine recovery, WAL takeover, cloud discovery histories, and doctests.
`qualification-fuzz.yml` replays preserved inputs and runs bounded fuzzing.
`qualification-package.yml` checks MSRV, feature combinations, release
dependencies, the quick start, CLI behavior, and package contents.

| Workflow | Push to `main` | Pull request | Schedule |
| --- | --- | --- | --- |
| `ci.yml` | yes | every PR | nightly |
| `qualification-cloud.yml` | | code changes | nightly |
| `qualification-package.yml` | | code changes | weekly |
| `qualification-fuzz.yml` | | `fuzz/` changes | nightly |
| benchmark workflows | | | per tier |

Code changes means `crates/`, Cargo manifests, the lockfile, toolchain files, or
the workflow itself. Every workflow can also be dispatched for a candidate.

Record each qualification run against the same source SHA for release evidence; there is no aggregate release workflow.

Path-filtered checks must not be unconditionally required by branch protection:
a path-filtered workflow can leave its check pending for unrelated changes.
GitHub-managed CodeQL runs alongside CI. Documentation and package checks are
available before publication and are not deferred to the publish workflow.

To check provider features independently when changing their dependencies:

```bash
cargo check --locked -p cntryl-midge --all-targets --no-default-features
cargo check --locked -p cntryl-midge --all-targets --no-default-features --features cloud-aws
cargo check --locked -p cntryl-midge --all-targets --no-default-features --features cloud-azure
cargo check --locked -p cntryl-midge --all-targets --no-default-features --features cloud-gcp
cargo check --locked -p cntryl-midge --all-targets --no-default-features --features cloud-oci
```

These commands check compilation only. The provider integrations run transport contracts
and cache-loss recovery for S3-compatible storage, Azure Blob, GCS XML, GCS JSON,
and OCI's S3-compatible configuration. Sqrzl S3 tests exercise the shared AWS
protocol implementation; OCI tests use `OciObjectStorageConfig` with a local
endpoint override, not the native OCI API.

The scheduled fuzz workflow builds every registered target and runs bounded
smokes. Local smoke commands should use the same time and per-input bounds.

The `engine_differential` target (#951) drives the public engine API from the
input bytes (multi-key transactions, TTL, range deletes, snapshots, flushes,
compactions, reopens, power-loss crashes) and checks every read against a
`BTreeMap` model; the driver lives in `tests/support/differential.rs` and
`tests/engine_differential.rs` runs it as a proptest with 256 cases
(`PROPTEST_CASES` overrides) plus the corpus seeds. The **Fuzz Qualification**
workflow replays preserved failures, smokes every registered parser target for
30 seconds, and runs `engine_differential` for five minutes with AddressSanitizer,
a 512-byte input bound, and a 10-second per-input timeout. These are bounded
checks, not a proof of exhaustive coverage. Inspect execution/coverage progress
and preserve failures and useful new corpus entries.

An extra 30-, 60-, or 240-minute differential campaign can be selected with
`extended_minutes` in **Fuzz Qualification**. It runs after the bounded checks
with `-s none` for more history exploration and defaults to off. Longer
campaigns are useful for storage/recovery changes and recent findings; a fixed
four-hour duration is not a routine release gate. The weekly fuzz schedule runs
the bounded checks.
A finding is a `flea` with a regression test; the fuzzer is never left failing
silently. See the [release checklist](../operations/release-checklist.md) for
the manual workflow and artifact review.

Sqrzl provider-engine tests require the `sqrzl-tests` feature. The
`qualification-cloud.yml` workflow uses a GitHub-managed Sqrzl service and runs
the all-feature suite through Docker and Cargo. Once selected, an unreachable
emulator is a hard failure; there is no runtime skip that can be confused with a
passing qualification.
The provider contract includes a zero-byte object PUT/HEAD/GET/DELETE lifecycle
because empty authority documents occur in the WAL and metadata paths and some
real providers require an explicit `Content-Length: 0`. Provider unit tests also
reject redirects and undocumented mutation success statuses.

Sqrzl is the authoritative continuous cloud qualification environment for this
repository. Manual real-cloud integration testing validates emulator fidelity
and deployment-specific assumptions; it is not a credential-bearing CI
dependency. Any provider difference found manually should become a deterministic
Sqrzl scenario and Midge regression test. See the
[cloud qualification policy](cloud-qualification-policy.md).

## Trust Matrix

Use this matrix when updating guarantees or reviewing whether Midge is safe enough to evaluate.

| Guarantee | Representative tests |
|---|---|
| restart after committed writes restores state | `tests/durability.rs` — `should_restore_committed_write_given_local_restart_when_sync_commit_returned` |
| truncated WAL tail keeps valid prefix only | `tests/durability.rs` — `should_skip_corrupted_wal_tail_given_truncated_tail_when_recovering` |
| corrupted durable WAL prefix fails strict recovery | `tests/durability.rs` — `should_fail_strict_but_salvage_valid_prefix_given_corrupted_first_wal_frame_when_reopening` |
| flush failure does not publish orphan SST state | `tests/fault_injection.rs` — `should_ignore_orphan_sst_when_flush_intent_log_save_hits_no_space` |
| flush restart recovers from WAL after interrupted publish | `tests/fault_injection.rs` — `should_retry_flush_given_transient_publish_failure_when_reopening` |
| compaction crash before publish keeps input SSTs authoritative | `tests/fault_injection.rs` — `should_retain_input_ssts_given_compaction_failure_before_manifest_publish` |
| compaction crash after publish keeps data visible and cleanup idempotent | `tests/fault_injection.rs` — `should_not_delete_input_ssts_given_compaction_gc_failure_after_manifest_publish` |
| iterators honor tombstones and latest-version resolution across SST boundaries | `tests/engine_api.rs` — `should_respect_range_tombstones_given_delete_range_when_scanning`, `should_return_latest_value_across_levels_given_overwrite_in_newer_sst_when_scanning` |
| strict vs salvage recovery is explicit | `tests/durability.rs` — `should_fail_strict_open_when_wal_is_corrupt`, `should_open_in_salvage_mode_when_wal_is_corrupt` |
| pre-ledger (format 3 and older) and future-format fixtures fail with `CompatibilityError` | `tests/storage_layer.rs` — `should_reject_populated_release_v3_fixture_given_unsupported_format_when_reopening`, `should_reject_future_v11_fixture_when_reopening` |

## External-Adopter Gate

Before inviting external evaluators, run at least:

```bash
cargo test --test fault_injection --features failpoints -- --test-threads=1 external_adopter_smoke
cargo test --test durability -- durability_wal
cargo test --test fault_injection --features failpoints -- --test-threads=1 failure_injection
cargo test --test fault_injection --features failpoints -- --test-threads=1 chaos_compaction
cargo test --test engine_api -- engine_iterators
cargo test --test storage_layer -- compatibility_fixtures
```

This is the minimum “safe enough to try” gate for local-disk evaluation.

## Where To Add Tests

- `src/**`: unit tests for WAL parsing, corruption detection, sequence ordering, and other local invariants
- `tests/**`: end-to-end recovery, flush publication, compaction publication, iterator correctness, and restart behavior

Prefer extending an existing file when the guarantee already has a home. Add a new file only when it becomes a clearer public test category.

For engine integration tests, choose the target by the behavior the assertions cover.
The following filters select the relevant cases in `crates/midge/tests/`.

| Behavior | Target | Module or filter |
| --- | --- | --- |
| Open options, defaults, and workload profiles | `api_contracts` | `config_api::` |
| Entry limits and write stalls | `entry_size_admission`, `write_backpressure` | `oversized`, `should_continue_writing` |
| Expected values and concurrent commits | `transactions` | `transaction_assertions::`, `transaction_conflicts::`, `commit_visibility::` |
| Spill recovery, run cleanup, and WAL framing | `transactions` | `transaction_spill` |
| Flush visibility and compaction publication | `engine_api` | `flush_visibility::`, `engine_compaction::` |
| SST visibility and storage verification | `storage_layer` | `sst_visibility::`, `storage_verification::` |
| Directory cleanup on open | `startup_directory_contents` | `reopen` |
| Backup consistency and path isolation | `backup_consistency`, `backup_paths` | `backup`, `restore` |
| Cloud disk admission and transaction spill pressure | `cloud_admission` | `cloud_local_disk_admission::`, `transaction_spill::` |
| Cloud recovery, eviction, and garbage collection | `cloud_core` | `cloud_persistence_hardening::`, `hybrid_storage::`, `engine_gc_cloud::` |
| Runtime metrics and request deadlines | `observability` | `runtime_metrics::` |
| Verify CLI exit codes and JSON reports | `verification_cli` | `should_exit`, `should_emit_v1` |

Use the serial `fault_injection` target for scenarios that need exclusive
access to process-global failpoints. Keep ordinary recovery and verification
cases in their feature suites so they run with default features. A subprocess
that uses `--exact` must select a child in the same test binary.

## Test Through the Real Entry Point

Behavioral tests must enter through the same public or crate-level boundary as
production. Do not populate private queues and call an internal drain method
directly. For example, a write-coalescing test should submit concurrent
`Transaction::commit` requests (or the runtime `submit` boundary) and assert
the durable result plus the coarse mechanism metric. Calling a hypothetical
`drain_as_leader` directly only proves the helper works, not that production
can reach it.

Review heuristic: would the test still prove the behavior if the internal
method were deleted and its implementation inlined into its caller? If not,
move the test to the real entry point or explicitly classify it as a local unit
invariant rather than mechanism-reachability evidence.

The `commit_visibility` module in `tests/transactions.rs` checks every value
after concurrent commits through the public engine. The event-loop test
`should_coalesce_independent_buffered_transactions_into_one_wal_append` in
`src/runtime/event_loop/write_batch/tests.rs` checks that three transactions
produce one WAL append and three successful responses.

## Acceptance Evidence Before Merge

Every pull request must translate each linked issue criterion into a checked
acceptance-audit entry. Each entry names the exact evidence, identifies the
production entry point (or honestly labels a local invariant), and records
whether the implementation follows the requested approach or intentionally
uses a different resolution. A renamed pre-existing test is not new evidence,
and a partial assertion must not be presented as satisfying a stronger value,
failure, recovery, or performance contract.

The `PR Acceptance / Acceptance evidence` check validates this structure and
rejects unchecked criteria. It cannot decide whether engineering evidence is
correct; that remains an adversarial reviewer responsibility. Its purpose is
to make omissions and changed interpretations visible before merge rather than
discovering them in a later issue sweep.

## Mechanism Observability

Coarse counters are deliberate operator and testing contracts, not dumps of
private state. `wal_append_count` versus logical commits demonstrates runtime
transaction coalescing. `durability_waiters_fanned_out_total` counts waiters
completed through keyed durability events and is distinct from write
coalescing. V4 point reads expose `sst_bloom_checks_total` and
`sst_bloom_rejects_total` alongside `sst_data_blocks_read_total`;
`tests/observability.rs` (`should_reject_absent_key_with_bloom_without_reading_data_block`) proves through the public engine path that a
persisted bloom is consulted and a definite rejection avoids a data block
read. Add counters only for shipping mechanisms. Do not recreate a sparse-index
counter after that dormant implementation was removed.

`abandoned_runtime_requests_total` and `late_runtime_responses_total` are a pair
and must be read together. The first counts callers that stopped waiting for a
runtime response; the second counts responses that arrived with no caller left to
receive them. A runtime-response `MidgeError::Timeout` removes the caller's
route but does not cancel work the runtime already accepted. Both counters cover
routed requests and the inline transaction path, which does not use the router's
pending table. Tests and diagnostics may use the pair to measure aggregate
timeout and late-response behavior, but must not correlate their deltas with one
request or infer whether a timed-out mutation succeeded: unrelated requests and
error responses contribute to the same totals.

When two implementations of one concept deliberately coexist, keep a shared
corpus differential test that proves agreement. Do not preserve an alternate
implementation solely to satisfy this convention: delete nonshipping variants
instead. The PR8 compression work removes the fast-accept alternate, so no
differential test should reintroduce it.

## Shared Test Infrastructure Review

Treat failpoint registries, shared statics, temporary-directory helpers, and
chaos/fault-injection adapters like production code. Reviews must confirm:

- shared locks recover from poison instead of cascading one panic;
- every test reusing a failpoint name uses the same mutex/gate as existing users;
- new fixture behavior has a regression through a real test entry point.

## Crash-Trigger Evidence

Every subprocess crash test must prove that its intended boundary fired. Use
`tests/common/crash.rs` to configure the named failpoint (or record a named
logical boundary), sync the per-scenario trigger sentinel, and validate both
the OS-level abort and exact sentinel in the parent. A trailing child
panic is only a failure fallback; it must never satisfy the parent assertion.
The shared validator includes child stdout and stderr when the child exits at
the wrong boundary.

Counted or randomized crash points must also print their selected seed or
offset on every run and accept an environment override so CI failures are
replayable. Keep each production path's failpoint names unique: direct and
spilled transaction commit paths, for example, must never consume the same
global counter.

Crash fixture call sequence using the integration test's `crash` helper:

```text
crash::configure_abort_failpoint("midge::component::boundary", "scenario");
// Parent:
crash::run_child_expect_abort(&mut command, "scenario", "midge::component::boundary", db_path);
```

## Naming

Use:

- `should_<behavior>_given_<context>_when_<condition>`

The test name should state the promised behavior, not just the API call being made.

## AAA Structure

For non-trivial tests, use a visible Arrange / Act / Assert structure.

```rust
#[test]
fn should_preserve_valid_prefix_given_truncated_wal_tail_when_recovering() {
    // Arrange

    // Act

    // Assert
}
```

## Notes

- Legacy tests still exist and are being tightened gradually.
- Prefer durable local-disk coverage for trust-critical tests unless the behavior is specifically cloud-only.
- Informational tests that only print status are not sufficient for trust guarantees; each guarantee should have an asserted outcome.

The [#808 regression inventory](wal-redesign-808.md) documents the named WAL
audit baseline runner and its acceptance boundary. Its Sqrzl-only case,
`predecessor-cache` in `tests/fault_injection/wal_authority_regressions.rs`, runs
in `qualification-cloud.yml`; the baseline runner selects it with
`--with-sqrzl`. All regressions are active in their Cargo targets, including
unresolved failures.

## Recovery progress and watchdog checks

Run the recovery regressions through the engine library. The five
`recovery_progress_tests` cases use the actual remote WAL planner and replay,
SST inventory, and journal reader. They check exact recovery results and
credit only the active caller. Holding the first range read or inventory HEAD
through its timeout must yield zero completed work. The sixth case checks
that a failed remote probe earns no credit even when salvage retains the local SST.

```sh
cargo test --locked -p cntryl-midge --lib --features internal-testing -- \
  recovery_progress_tests:: should_not_report_recovery_progress_when_salvage_retains_local_sst_after_failed_probe \
  --test-threads=1
```

Run the held-worker and write-pressure cases serially. The flush tests pause
build or publication and check foreground progress and writer lease retention.
The L0 case holds pressure recovery, verifies rejection before WAL admission,
then releases compaction and checks the recovered keys.

```sh
cargo test --locked -p cntryl-midge --test fault_injection --features failpoints -- \
  --test-threads=1 background_flush_pipeline:: l0_pressure::
```

For a concurrent workload, run one four-client stage with the Tier 5
`cntryl-stress` watchdog. This smoke run uses the workflow's 60-second
no-progress limit and a separate 180-second total limit.

```sh
MIDGE_TIER5_DURATION_SECS=9 MIDGE_STRESS_COMPARISON_CLIENTS=4 \
  cargo bench --locked -p cntryl-midge --features stress-soak --bench tier5_stress_workloads -- \
  --workload tier5_balanced_local --profile smoke --samples 1 --warmup-samples 0 \
  --no-progress-timeout-secs 60 --timeout-secs 180
```

Check the new `balanced-local-*` directory under `crates/midge/target/midge-stress/`.
In `workload-status.json`, expect `status` to be `passed`, positive
`progress_completed_units`, and two successful shutdowns. In
`verification-summary.json`, expect all six flush and reopen checks to pass
with zero value mismatches. See [Benchmarks](benchmarks.md) for the longer runs.

The pinned `cntryl-stress` crate tests watchdog expiry in its own harness.
`stale_heartbeat_returns_a_typed_no_progress_failure` checks the
`no_progress_timeout` result, zero completed units, and exit code 124.
The former 20-case campaign used a three-second idle limit and isolated child
processes under CPU contention. Its results apply to the historical revision.
The current commands check recovery credit, blocked engine workers, and a
concurrent workload with the Tier 5 watchdog interval.
