# Migration guide

## 0.12.1 to 0.13.0

The database and SST formats are unchanged. The write options, the settings and
the error type are not.

To upgrade, stop writes, shut down cleanly, keep a verified backup, and open the
same storage with 0.13.0. To roll back, do the same with 0.12.1 and the
application version that used it. Both directions are tested on local and
simulated cloud storage.

### Write options

`WriteOptions` now has three levels, which mean the same on every storage. They
say when a write becomes safe:

- `strict()`: when the commit returns. Synced on local storage, uploaded on
  cloud storage.
- `buffered()`: soon after the commit returns. A crash before that can lose it.
- `best_effort()`: when its data is flushed.

| 0.12.x | 0.13.0 |
|--------|--------|
| `sync()` | `strict()` |
| `cloud_strict()` | `strict()` |
| `cloud_buffered()` | `buffered()` |
| `cloud_async()` | `strict()` or `buffered()`, see below |
| `buffered()`, `best_effort()` | unchanged, and `buffered()` now works on cloud storage |
| `policy()`, `DurabilityPolicy` and the `is_*` methods | removed |

`cloud_async()` waited for the local sync but not for the upload, and nothing
does exactly that now. **Changing it to `buffered()` gives up the local sync**,
so a crash of the process or machine can lose the last commits. Use `strict()`
where that is not acceptable; it also waits for the upload. To confirm a
`buffered()` commit later, pass the sequence from `commit()` to
`Engine::wait_cloud_durable`.

No option is refused for its storage any more, so code that expected
`InvalidArgument` for a mismatch no longer gets it.

An empty read-write commit with `strict()` now waits on cloud storage until
every earlier logged commit is uploaded, as it already synced them on local
storage. With `cloud_strict()` it waited for nothing.

Dashboards change too. The `midge.durability` attribute is `strict`,
`buffered` or `best_effort`: `sync` and `cloud_strict` became `strict`, and
`cloud_async` is gone. In `RuntimeMetricsSnapshot::latency`, `commit_sync` and
`commit_cloud_strict` became `commit_strict`, and `commit_cloud_async` is gone.

### Commit

`commit()` returns the sequence, and `commit_with_sequence()` is gone. Code that
needs `MidgeResult<()>` can end with `tx.commit(options)?; Ok(())`.

### Settings

Midge derives most sizes, limits and schedules from the memory budget. The
settings that only tuned Midge itself are gone:

| 0.12.x | 0.13.0 |
|--------|--------|
| `runtime_response_timeout`, `storage_io_timeout` | `operation_timeout`; one storage request gets half of it |
| `with_memtable_flush_threshold` | `with_memtable_size_limit`; a memtable is flushed when it reaches its size |
| `lease_clock_skew_tolerance` | always half of `lease_ttl`, which was the default |
| `cloud_write_policy` | removed; commit with `strict()`, or wait for a `buffered()` commit with `Engine::wait_cloud_durable` |
| `workload`, `WorkloadProfile` | removed; use `Goal::Throughput` for heavy writes, see below |
| `background_compaction`, `compaction_concurrency`, `flush_concurrency`, `compaction_levels`, `write_backpressure` | removed |
| `transaction_memory_pool_size`, `drop_transaction_wait_timeout` | removed |

`WriteHeavy` doubled the memtable of the `Goal` and let 8 files collect in L0
before a compaction, except with `Goal::Latency`. `ReadMostly` halved the
memtable, which left more memory for the block cache. Now only the `Goal`
decides: 256 MiB and 6 files for `Throughput`, 64 MiB and 3 files for
`Latency`, 32 MiB and 4 files for `Economy`, within the memory budget. Cloud
writes were as fast without `WriteHeavy` in our measurements, and local writes
within a few percent. To get the old memtable size, set
`with_memtable_size_limit`. `build()` refuses a size that does not fit the
memory budget, while the automatic one is reduced to fit.

The defaults of 60 seconds for an operation and 30 seconds for a storage request
are unchanged. A database whose `compaction_levels` were changed opens with the
default levels.

Removed from `OpenOptions`: `memtable_flush_threshold()`, which equals
`memtable_size_limit()`, `runtime_response_timeout()`, now
`operation_timeout()`, and `storage_io_timeout()`, `block_size()`,
`wal_buffer_size()`, `target_sst_size()`, `cloud_write_policy_value()`,
`workload()`, `write_backpressure()`, `compaction_levels()`,
`drop_transaction_wait_timeout()`, `otel_meter()` and
`l0_compaction_trigger()`. `Query::effective_start`, `effective_end` and
`effective_cache_fill` are gone too.

A test that needs a removed setting, for example to turn compaction off, can
enable the `internal-testing` feature in its dev-dependencies and use the same
name with the suffix `_for_testing`, without a leading `with_`. `workload` and
`with_simulated_cloud_local_storage_budget` have no replacement. Those names can
change in any release.

### Traits

`EngineApi`, `EngineAdministration`, `TransactionConditions`, `DynEngine`,
`DynTransaction` and `ErasedEngine` are gone. `TransactionApi` stays. Use
`Engine` itself, or a small trait of your own with the calls that you need.

### Errors

`MidgeError::WriteStall` and `MidgeError::ResourceLimit` no longer carry a
`String`. They carry `WriteStall` and `ResourceLimit`, which answer `reason()`,
`family()` and `message()`. `Display` prints the same text as before. Replace
every match on that text with a match on the reason:

| 0.12.x text | Reason |
|-------------|--------|
| `column family N has no free L0 slot (` | `WriteStallReason::L0Slots` |
| `write stalled for CF N` | the first cause: `MemtableMemory`, `L0Slots`, `CompactionDebt`, `LocalDisk`, or `Deferred` when none is known |
| `memtable memory is held by retired generations` | `WriteStallReason::MemtableMemory` |
| `transaction needs ... WAL replay bytes` | `ResourceLimitReason::TransactionTooLarge { bytes, limit }` |
| `Resource limit: ` from a read or scan | `ResourceLimitReason::ReadMemory`, or `OverCapacity` when one read can never fit |

Both reason enums are `#[non_exhaustive]`, so a match needs a wildcard arm.
Code that builds these errors, for example in a test double, uses
`MidgeError::write_stall(reason, message)` or
`MidgeError::resource_limit(reason, message)`.

```rust,ignore
match tx.commit(WriteOptions::strict()) {
    Err(MidgeError::WriteStall(stall)) if stall.reason().can_clear() => {
        // Wait, rebuild the transaction and commit again.
    }
    Err(MidgeError::ResourceLimit(limit)) => match limit.reason() {
        ResourceLimitReason::TransactionTooLarge { .. } => { /* split it */ }
        reason if reason.can_clear() => { /* try again later */ }
        _ => { /* change the request or the configuration */ }
    },
    other => other?,
}
```

`can_clear()` says whether the same request can succeed later:

- every `WriteStallReason` except `ShuttingDown`;
- `ResourceLimitReason::Memory` and `ReadMemory`. `TransactionTooLarge`,
  `OverCapacity`, `Exhausted` and `Other` do not pass.

`MidgeError::is_definite_refusal()` is `true` for `WriteStall`,
`ResourceLimit`, `WriteConflict`, `Busy` and `Closed`: nothing of that commit
can apply later. `false` means only that this is not proven.

## 0.12.0 to 0.12.1

Both releases use database FORMAT 12 and SST V12. For a local or cloud
upgrade, stop writes, complete a clean shutdown, preserve a verified backup,
and reopen the same storage with 0.12.1. To roll back, repeat that procedure
with 0.12.0. Rolling back restores exposure to local flush stalls described
in [#1545](https://github.com/cntryl/midge/issues/1545).

Midge v0.12.0 creates and opens database FORMAT 12 with SST V12 only.
Midge v0.11.10 uses SST V5 with database FORMAT 9 or 10. See the
[format compatibility policy](../development/format-compatibility.md)
for the release boundary.

## 0.12.0 hard break

Upgrading or migrating a 0.11.x database to 0.12.0 is unsupported. Binary
rollback from FORMAT 12 to 0.11.x is also unsupported. Midge 0.12.0 rejects
older databases with `CompatibilityError` before changing them.

Start 0.12.0 in a new, empty directory. For cloud storage, use new, empty
prefixes and a new private cache. S3-compatible and Azure table storage
requires [object versioning](cloud-setup.md#object-versioning-and-lifecycle-rules).
Keep any 0.11.x deployment with its original storage and a compatible
0.11.x binary. Give each deployment access only to its own storage.

### API and behavior changes

- `Engine::upgrade_format_9` is removed.
- A writable engine always uses strict recovery. Remove the
  `OpenOptionsBuilder::recovery_policy` call. Use the read-only
  [`midge salvage`](../user-guides/verification.md#read-only-format-12-salvage).
- Remove calls to `OpenOptionsBuilder::block_cache_policy` and
  `OpenOptions::block_cache_policy_value`. SST V12 manages page caches within
  the read-memory budget.
- Give each planned cloud replacement a new, empty private cache. [Writer
  handoff](../user-guides/transaction-durability-contract.md#planned-writer-handoff)
  uses the selected shared state to recover the replacement.
- Backup artifacts have version 2. Restore an older artifact with the release
  that wrote it.
- Cloud lifecycle rules must cover the new
  [object keys](../development/format-compatibility.md#cloud-objects). Expire
  only noncurrent versions.

`cloud_async()` now waits for local WAL fsync and a durable recovery boundary.
Allow for cache sync latency and use `cloud_strict()` for remote confirmation.

Remove calls to `OpenOptionsBuilder::amortized_sync_floor` and imports of
`AmortizedSyncFloor`. Local synchronous commits always record the exact
synced WAL length. Complete a clean shutdown with the previous binary to
persist any outstanding boundary before switching binaries. This change
cannot retroactively identify damage in an old unrecorded interval.

## 0.11.9 to 0.11.10

Stop writers and complete `engine.shutdown(timeout)` before replacing the
binary or dependency. FORMAT 9 and FORMAT 10 databases open without a format
migration. Lease records and backup manifests keep their RFC 3339 timestamps.

Code that calls `cntryl_midge_durability::lease::LeaseClock::now()` directly
now receives `time::UtcDateTime`. Replace `clock.now().timestamp_millis()`
with `clock.now_millis()`. The engine's public clock still reports Unix
milliseconds through `Clock::now_millis()`.

Rollback to 0.11.9 is supported. If a 0.11.10 writer crashed, complete recovery
with 0.11.10 and shut it down cleanly before restarting with 0.11.9. If recovery
fails, restore a verified backup.

## 0.11.8 to 0.11.9

Stop writers and complete `engine.shutdown(timeout)` before replacing the
binary or dependency. FORMAT 9 and FORMAT 10 databases open without a format
migration. A cloud writer that loses its lease after publishing a WAL catalog
entry now stops and fails outstanding durability waits. Let the current lease
holder recover the published entry before resuming writes.

Rollback to 0.11.8 is supported. If a 0.11.9 writer crashed, complete recovery
with 0.11.9 and shut it down cleanly before restarting with 0.11.8. If recovery
fails, restore a verified backup.

## 0.8.0 to 0.9.0

Stop writers, complete `engine.shutdown(timeout)`, and preserve the database
and any cloud prefix before replacing the binary or dependency. Existing
FORMAT 9 and FORMAT 10 databases open without a format migration.

Update downstream `RuntimeMetricsSnapshot` struct literals for the new
`retired_memtable_bytes` and `memory_budget` fields. Exhaustive patterns can
use `..` when the consumer reads only selected fields. Recheck the engine
memory and disk budgets under peak scan, write, and recovery load. The
[performance tuning guide](performance-tuning.md) describes the available
reservation metrics and budget controls.

Rollback to 0.8.0 is supported with constraints. If the 0.9.0 writer crashed,
reopen with 0.9.0 and let recovery complete. Stop that writer cleanly, then
restart with the 0.8.0 binary or dependency and its application configuration.
Transaction spill files are temporary and use a new encoding in 0.9.0.
If recovery fails, restore a verified backup before restarting on 0.8.0.

## 0.7.0 to 0.8.0

Stop writers, complete `engine.shutdown(timeout)`, and preserve the database
and any cloud prefix before replacing the binary or dependency. Existing
FORMAT 9 and FORMAT 10 databases open without a format migration.

Applications using `telemetry` or `telemetry-otlp` can keep those feature names
or switch to `otel`. Configure the subscriber, tracer and meter providers,
and any exporters in the host before opening the engine. For OTLP, install the
exporter through the host's OpenTelemetry SDK, move the endpoint to its
configuration, set sampling on the tracer provider, and shut down the providers
when the host exits. See the
[OpenTelemetry guide](opentelemetry.md).

Rollback to 0.7.0 is supported with constraints. If the 0.8.0 writer crashed,
reopen with 0.8.0 and let recovery complete before downgrading. Then stop the
writer cleanly, replace the binary or dependency, and restore the previous
application telemetry configuration. If recovery fails, restore a verified
backup instead of attempting recovery with 0.7.0.

## 0.5.3 to 0.6.0

An existing FORMAT 9 database opens under 0.6.0 without migration. The default
for new persistent databases also remains FORMAT 9. To opt in to FORMAT 10,
stop every process using the database, complete `engine.shutdown(timeout)` on
any open engine, and verify a restorable application-level backup. Then run the
explicit upgrade with the same storage options used to open the database:

```rust
use std::time::Duration;
use cntryl_midge::{Engine, OpenOptions};

let opts = OpenOptions::local("./db").build()?;
Engine::upgrade_format_9(&opts, Duration::from_secs(30))?;
let engine = Engine::open(opts)?;
```

The upgrade strictly validates the FORMAT 9 metadata before selecting FORMAT
10. Ambiguous or damaged history is rejected without weakening FORMAT 9
recovery. Cloud upgrades install a persistent compatibility gate before
selecting FORMAT 10; v0.5.3 is rejected before it can mutate startup metadata.
An interrupted cloud upgrade can resume when a 0.6.0 engine opens the database.

Treat this as a one-way format transition for older binaries. After FORMAT 10
is selected, v0.5.3 cannot open the database. To return to v0.5.3, restore a
verified backup made before the upgrade or export and import the logical data.
Writes made after that backup are not present in the restored database.

## 0.5.2 to 0.5.3

0.5.3 keeps the 0.5.2 persisted formats and needs no logical migration. Either
version reads data written by the other. Upgrade the same way as 0.5.1 to
0.5.2: stop writers, complete `engine.shutdown(timeout)`, preserve the database
and cloud prefix, and replace the binary or dependency.

Nothing changes unless an application opts in:

- `compaction_levels` changes level sizing. Do not reopen a store with a
  smaller `max_levels` than the depth it already uses; the open is refused and
  the store is left untouched.
- `amortized_sync_floor` trades lost-write detection inside a small window for
  strict-commit throughput. Read the durability contract before enabling it.

Builds that named the `cloud_integration` Cargo feature must drop it or use
`cloud-all`.

Rolling back to 0.5.2 needs no data change. Remove the two builder calls first,
since 0.5.2 does not have them.

## 0.5.1 to 0.5.2

The 0.5.2 candidate keeps the 0.5.0 and 0.5.1 persisted formats and needs no
logical migration. SSTs written by either version are readable by the other,
so a database can move between the two binaries without a conversion step.
Upgrade the same way as 0.5.0 to 0.5.1. Stop writers, complete
`engine.shutdown(timeout)`, preserve the database and cloud prefix, and replace
the binary or dependency.

SST readers now charge the engine memory budget (`memory_budget`) what they
actually retain, and blooms are about 1.5× larger. Deployments that sized
their budget from 0.5.1 reader charges will see different admission counts:
usually more open readers for large SSTs, and slightly more bloom memory per
SST. Re-check budget sizing against the deployment's own SSTs.

Rolling back to 0.5.1 restores the slower version-run lookups, larger index
charges and higher cloud cold-miss reads. It needs no data change.

## 0.5.0 to 0.5.1

The 0.5.1 candidate preserves the 0.5.0 persisted formats; it does not require
a logical migration. Stop writers, complete `engine.shutdown(timeout)`,
preserve the database and cloud prefix, and replace the binary or dependency.
Qualify application reads, writes and restart recovery, including recovery
after complete local-cache loss for cloud storage, on the final candidate in
the deployment's actual environment.

An admitted column-family create or drop can now report `OutcomeUnknown` when
its result cannot be established. Reconcile the family catalog before
retrying. An uncertain local DDL journal write fences writes and metadata
changes until the engine is reopened.

Rollback to 0.5.0 reintroduces the column-family pressure, DDL outcome and
recovery bugs fixed by this candidate. Keep a verified backup and test the
intended rollback procedure before changing binaries; this guidance does not
establish that an unqualified candidate is ready for release.

## 0.4.x to 0.5.0

This is an incompatible format transition, not an in-place upgrade. Local
FORMAT 8/SST V4 stores and the previous cloud metadata layout cannot be opened
by 0.5.0. The new cloud layout uses lease v4, initialization sentinel v3 and a
separate committed pointer selecting immutable manifest snapshots and edits.
The cloud WAL publication catalog remains v3; that alone does not make an old
cloud prefix compatible.

1. Quiesce writers and use the matching 0.4.x binary to export application
   data and column-family definitions. Preserve expiration timestamps in the
   application export: ordinary public scans do not expose raw TTL metadata.
   Decide explicitly how to handle values already hidden by expiration.
2. Complete clean shutdown and retain a verified copy of the entire original
   directory or cloud prefix with the matching old binary. Preserve this copy
   independently of any ephemeral cloud cache.
3. Create a fresh 0.5.0 directory or an empty cloud prefix and fresh cache.
   Recreate column families and import the logical data and application TTL
   policy. Do not copy old FORMAT, WAL, SST, lease or pointer files into it.
4. Verify application counts and contents, reads, writes, TTL behavior and
   restart recovery before cutover. Run the local storage verifier where
   applicable and the engine's cloud verification/recovery checks, including
   complete cache loss, for the deployment's supported topology.

Rollback to the old binary against the new store is unsupported. Return to the
preserved 0.4.x store and binary; writes accepted after cutover are absent from
that copy and need application-level reconciliation. Never change format
markers manually. A proper in-place upgrade from 0.5.0 is required for the
planned 0.6.0 SST work but is not implemented by this release.

## 0.4.0 to 0.4.1

Version `0.4.1` fixes cloud WAL catalog allocation accounting during decode,
publication, retirement and startup salvage. It preserves the supported public
API and all persisted formats from `0.4.0`; no logical migration is required
solely for this patch. Stop writers, complete `engine.shutdown(timeout)`,
preserve the database and cloud prefix, and replace the binary or dependency.
Qualify application reads, writes and restart recovery, including recovery
after complete local-cache loss for cloud storage, at the deployment's actual
resource limits. Engine regressions alone do not qualify a hosting application.

Rollback to `0.4.0` is supported with constraints after a clean shutdown:
preserve all committed data and metadata and let the prior binary perform
ordinary recovery. The old catalog memory/admission failures return, so
rollback does not provide a viable recovery path for stores affected by those
failures. Keep a verified logical export and the prior broker/store as the
fallback. Upgrades from pre-`0.4` stores still require the logical migration
described below; this patch does not add an in-place format upgrade.

## `midge verify --json` schema version 1

The CLI success and error JSON objects include `schema_version: 1`. Consumers
of earlier unversioned output should update to require schema version 1 and
ignore unknown fields. The version applies to the CLI JSON contract, not to the
crate version or the public Rust `StorageVerificationReport` type. See the
[storage verification guide](../user-guides/verification.md) for the complete
field, error, exit-code, and local/cloud coverage contract.

## 0.1.0 to 0.1.1

Version `0.1.1` is a durability-correctness patch with no public API or
persisted-format change. Stop writers, complete `engine.shutdown(timeout)`,
preserve the database directory and relevant cloud prefix, then replace the
binary or crate version. Existing FORMAT 3, SST V4, manifest, and WAL data can
be opened directly without conversion.

Rollback from `0.1.1` to `0.1.0` is supported after a clean shutdown because
both versions write the same persisted formats. Do not roll back a live or
still-fenced process in place: stop it first and retain all WAL files so the
selected binary can perform ordinary restart recovery.

## 0.1.1 to 0.2.0

Version `0.2.0` introduces database FORMAT 4. FORMAT 3 remains readable, but a
writable `0.2.0` open upgrades its marker to FORMAT 4 in place before writing
manifest state. The manifest key-bound encoding changes from JSON byte arrays
to hex strings; both formats use SST V4. A read-only `midge verify` does not
upgrade the marker.

Before upgrading, stop writers, complete `engine.shutdown(timeout)`, and
preserve the full database directory and relevant cloud prefix. Test with a
separate copy, run `midge verify`, and exercise application reads, writes, and
restart recovery before switching traffic. Keep the original copy until the
new version is qualified in your environment.

Rollback has constraints. Do not open a database that `0.2.0` has writable-
opened with `0.1.1`; the older binary does not support FORMAT 4. To roll back,
restore the pre-upgrade database copy and use `0.1.1`. Any writes made after
that copy was taken will be absent from the restored database. Preserve a
logical export or application-level recovery path if those writes must be
retained.

## 0.2.0 to 0.3.0

Local databases remain at FORMAT 4 and SST V4. Quiesce writes, complete
`engine.shutdown(timeout)`, and preserve a verified copy of the full database
directory before upgrading. Run `midge verify` on a separate copy and test
application reads, writes, and restart recovery before switching traffic.
`midge verify --json` now uses schema version 1; update consumers of its
previously unversioned output as described above.

Provider-backed cloud storage changes its control metadata authority. Version
`0.3.0` commits immutable `FORMAT`, manifest, journal, and intent files under
`metadata/generations/` through a version 2 lease descriptor and uses a
version 2 DDL registry. It rejects the legacy lease and mutable metadata used
by `0.2.0`. There is no safe in-place upgrade of that prefix:

1. Quiesce application writes. While `0.2.0` can still read the old database,
   export every column family's logical key/value contents through its public
   API. Preserve application metadata needed to reconstruct TTL expiration;
   public scans do not expose the internal expiration timestamps.
2. Complete `engine.shutdown(timeout)` with `0.2.0`, stop all old writers, and
   preserve the entire original cloud prefix and local cache as the rollback
   copy.
3. With `0.3.0`, create a new empty cloud prefix and fresh local cache. Recreate
   the column families and import the logical data. Do not copy the old lease,
   DDL registry, WAL, or mutable metadata objects into the new prefix.
4. Test reads, writes, restart recovery, and recovery after local-cache loss
   before switching clients. Use the open-engine storage verifier for cloud
   diagnostics; the path-only `midge verify` command cannot inspect remote
   authority. Complete the required Sqrzl and deployment-specific qualification.

Rollback is supported with constraints. For a local database, restore the
verified pre-upgrade copy and use `0.2.0`. For cloud, binary rollback against
the new prefix is unsupported: return to the preserved original prefix and
its `0.2.0` binary. Never let an old writer open the new prefix. Writes made
after cutover are absent from the preserved copy and require a separate
application-level reconciliation path.

## 0.3.0 to 0.3.1

Version `0.3.1` preserves public Rust signatures and error variants, CLI JSON
schema version 1, FORMAT 4, SST V4, and cloud lease, DDL, and WAL catalog formats.
No offline export/import is required for a `0.3.0` database. Stop writes,
complete shutdown, and preserve a verified copy of the database directory and
relevant cloud prefix. Test Local and provider-backed recovery on a separate
copy before switching traffic.

Rollback is supported with constraints: restore the preserved pre-upgrade copy
and use `0.3.0`. Do not treat a salvage-mutated database as a qualified rollback
fixture. Writes made after that copy was taken need separate reconciliation.
These format statements do not remove the authority and recovery defects fixed
in `0.3.1`; returning to `0.3.0` also returns to its known defects.

## 0.3.1 to 0.3.2

Version `0.3.2` preserves FORMAT 4, SST V4, CLI JSON schema version 1, and cloud
lease, DDL, and WAL catalog formats. Existing Rust call sites and error variants
remain compatible; new options and diagnostics are additive. No offline
export/import is required for a `0.3.1` database. Stop writes, complete
`engine.shutdown(timeout)`, and preserve a verified copy of the database
directory and relevant cloud prefix. Exercise reads, writes, and restart
recovery on a separate copy before switching traffic.

Cloud transactions are invalid after lease loss. New transactions, point reads,
new scans, and the next advance of an active iterator return
`MidgeError::Fenced`, including when monotonic lease validity expires before
the lease-loss callback runs. A successor may reclaim the predecessor's remote
SSTs; process-local snapshot pins do not keep them readable across takeover.
Discard fenced transactions, shut down the predecessor, and reopen under a
healthy writer. Local and in-memory snapshot behavior is unchanged.

`OpenOptionsBuilder::open_timeout(Duration)` optionally bounds one aggregate
startup attempt. It defaults to no aggregate deadline. A timeout does not prove
that an entered syscall or provider mutation stopped; the startup worker retains
ownership while it settles. An unresolved acquisition can return
`LeaseIndeterminate`, and an immediate replacement may encounter a retained
lease. See the [API guide](../user-guides/api-guide.md) for retry and ownership
boundaries. Manual compaction now carries its original caller deadline through
publication rather than granting later phases a fresh allowance.

Rollback is supported with constraints: restore the preserved pre-upgrade copy
and use `0.3.1`. Salvage-mutated databases are excluded from rollback claims.
Writes made after that copy was taken require separate reconciliation. Returning
to `0.3.1` also restores its known lease, progress, and cloud read-authority
defects.

## 0.3.2 to 0.4.0

Version `0.4.0` fixes false-absence reads at duplicate SST successor
boundaries. It also introduces breaking database FORMAT 8, cloud WAL catalog
v3, and cloud lease metadata version 3. FORMAT 8 requires SST V4 and durable
per-family flush frontiers; current binaries reject database formats 1 through
7. Cloud catalogs of any version other than 3 are rejected. These formats have
no in-place upgrade or migration path.

The public Engine API remains usable, but the public storage integration
interfaces are source-breaking. Applications implementing custom
`CloudBackend`, `LeaderStore`, or filesystem capabilities must update their
implementations. `MidgeError::OutcomeUnknown` is a new public error variant;
applications with exhaustive error matches must handle it. WAL checkpoint
metrics now expose per-family flush frontiers instead of the removed manifest
sequence fields.

Move existing data logically:

1. Stop writers and complete `engine.shutdown(timeout)` with `0.3.2`.
2. Preserve the complete database directory and relevant cloud prefix as the
   rollback copy.
3. With `0.3.2`, export every column family's logical key/value contents
   through the public API. Preserve application metadata needed to reconstruct
   TTL expiration; public scans do not expose internal expiration timestamps.
4. With `0.4.0`, create a new local database or cloud prefix, recreate the
   column families, and import the exported data. Do not copy old WAL, lease,
   catalog, or metadata files into the new database or prefix.
5. Run `midge verify`, then test application reads, writes, and restart
   recovery on a separate copy. For cloud, complete the required Sqrzl or
   deployment-specific provider qualification before switching traffic.

Rollback requires restoring the preserved original database and using
`0.3.2`. Older binaries must not open a FORMAT 8 database or a catalog v3
prefix. Writes made after the export require separate application-level
reconciliation.

## FORMAT 3 and SST V4

FORMAT 3 is a breaking local-storage transition. It requires checksummed SST
V4 files and rejects FORMAT 1/2 databases and SST V1-V3 files. There is no
in-place conversion and no legacy read fallback.

Migrate with the old binary while it can still read the source database:

1. Stop writers and complete `engine.shutdown(timeout)`.
2. Preserve the entire old database as a rollback copy.
3. With the old binary, enumerate every application column family and export
   every logical key/value pair through the public transaction/scan API.
4. Create a new empty database with the new binary and recreate the column
   families, then import the exported values.
5. Run `midge verify` and application read/restart tests against the new
   database before switching traffic.

TTL expiration timestamps are internal metadata and are not returned by a
public scan. Applications that need to preserve TTL during this logical
migration must export their own expiration source of truth and reconstruct the
remaining TTL when importing. Do not overwrite the old database: it is the
only binary rollback path. Older binaries cannot open a FORMAT 3 database.

## Cloud provider configuration

The provider-backed cloud configuration API intentionally changed before
1.0. Replace `CloudStorageBuckets` with one `CloudStorageLocation` passed to
`OpenOptions::cloud`. If separate locations remain necessary, construct a
`CloudStorageTopology`, apply the per-class overrides, and pass it to
`OpenOptions::cloud_multi`.

Direct field construction and field pattern matching on `CloudProviderConfig`
is no longer supported. Construct `AwsS3Config`, `AzureBlobConfig`, `GcsConfig`,
`OciObjectStorageConfig`, or `S3CompatibleConfig`, then pass it directly to
`CloudStorageLocation::new`; the existing unambiguous
`CloudProviderConfig::aws_s3`, `azure_blob`, `gcs`, and related helpers remain.
Credential and endpoint modifiers now live on their provider-specific config,
which prevents cross-provider credential combinations. `OpenOptions::build`
performs structural validation only and may therefore reject names or endpoints
that older releases deferred until startup.

## FORMAT 8 and cloud WAL publication catalog v3

FORMAT 8 (#819) is a breaking pre-1.0 transition with no in-place upgrade
and no format migration. Binaries reject FORMAT 1 through 7 with
`CompatibilityError` and leave the marker untouched. FORMAT 8 metadata keeps
no compatibility encodings: a manifest journal record without its edit
envelope is corruption, manifest key bounds must be hex strings, and
per-family flush frontiers must be canonical and consistent.

Cloud databases also move to publication catalog format version 3. The
catalog keeps its object keys, `wal/publication-catalog.v1.json` and
`wal/publication-catalog.v1.mirror.json`, but its document is a chain: an
anchor, entries that each link the one before, the next segment id, a sequence
floor, sealed-segment record counts and per-family maximum sequences. Startup
rejects a catalog of any other version with
`CompatibilityError` and leaves both copies unchanged; it neither converts
the catalog nor repairs it from the mirror. Do not edit either catalog copy by
hand.

Move each database logically:

1. Stop writers and complete `engine.shutdown(timeout)` with the old binary.
2. Preserve the old database directory and, for cloud databases, the old
   prefix and local cache as the rollback copy.
3. With the old binary, export every column family's logical key/value
   contents through the public API.
4. With the new binary, create a new empty database or cloud prefix, recreate
   the column families, and import the logical data.
5. Run `midge verify` and application read, write and restart tests, plus the
   required Sqrzl or real-cloud qualification for cloud databases, before
   switching traffic.

Rollback is unsupported within the new database or prefix. Roll back by
restoring traffic to the preserved original with its old binary; older
binaries must not open a FORMAT 8 database or read a version 3 catalog.

## Cloud WAL publication catalog v1

Cloud WAL publication catalog format v1 was a breaking persisted-layout
change. Current binaries reject a v1 catalog; see the FORMAT 8 section above.
Sealed objects use
`wal/epochs/<writer-epoch>/<segment-id>.wal`, and
`wal/publication-catalog.v1.json` and its identically encoded
`wal/publication-catalog.v1.mirror.json` recovery copy represent the sole
authority for remote WAL recovery. Releases that read catalog v1 create the
mirror when opening a valid primary-only v1 deployment. A database prefix that
contains the older segment-only `wal/<segment-id>.wal` layout without a v1
catalog is rejected explicitly;
Midge does not guess whether those objects were published before or after a
lease takeover. Epoch-scoped WAL objects without the catalog are also rejected
as ambiguous instead of being silently ignored during catalog initialization.
Preserve the old database, open/export it with a compatible release, then
import into a new prefix. Do not synthesize a catalog by hand.

Migrate cloud WAL state as a logical database move:

1. Stop writers and complete `engine.shutdown(timeout)` with the compatible old
   binary.
2. Preserve the old database prefix and local cache as the rollback copy.
3. Export every column family's logical key/value contents while the old binary
   can still recover the segment-only layout.
4. Create a new empty prefix with the new binary, recreate the column families,
   and import the logical data.
5. Verify reads, writes, restart recovery, and the required Sqrzl or real-cloud
   qualification before switching traffic.

Rollback is unsupported within a migrated prefix. Roll back by restoring
traffic to the preserved old prefix with its compatible binary; do not let an
older binary open or write the new prefix.

## General rollout checks

For any Midge binary upgrade:

1. Stop writers and complete `engine.shutdown(timeout)`.
2. Preserve the database directory, local WAL, and relevant cloud prefix as a
   recoverable copy.
3. Test the new binary against a separate copy with verification and
   compatibility checks.
4. Roll forward only after reads, writes, restart recovery, and required cloud
   qualification pass.

If the application intentionally abandons a database, recreate it from its
source of truth after preserving any required evidence. That is not a generic
repair step.
