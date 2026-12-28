# Storage verification

`midge verify --json <db-path>` performs a read-only verification pass over a
local-mode database directory. Its `verification_scope` is `local_path`: the
CLI has no provider configuration. It refuses an explicit FORMAT 11 cache
claim. Earlier formats may lack evidence that a path is a cloud cache.
Use this command only with a local-mode database path.
It does not open an engine, acquire provider credentials, or inspect cloud
objects. Do not use it to establish the authority or completeness of
provider-backed cloud storage. For an open engine, use
`Engine::storage_verifier().verify_storage(timeout)`; a cloud-mode report sets
`authoritative` to `false` because the pass does not claim full
remote-authority coverage.

Verification does not repair storage. Preserve the database and its WAL if the
command reports corruption or an inaccessible path. See the
[operator runbook](../operations/operator-runbook.md) and
[migration guide](../operations/migration-guide.md) before using verification
as part of an upgrade.

FORMAT 9 verification reads the manifest snapshot and journal. FORMAT 10
verification reports the last edit selected by `metadata/HEAD`. The legacy
snapshot and journal may remain after an upgrade. Their contents have no
authority over the selected generation.

The development CLI can inspect a local FORMAT 11 journal without opening a
writer or upgrading an existing store. It requires the local namespace claim,
the exact format marker and the selected `ROOT`. It validates the manifest,
intents, sealed WAL history and selected active prefix. It checks the digest
and decodes every page of each live or prepared V6 table on the same file
handle. A changed selection invalidates the inspection. Never use an
incomplete verification pass as evidence that a store is safe to serve.

For FORMAT 11, `manifest_epoch` is the generation of the root selecting the
verified manifest. `manifest_files_verified` counts live tables.
`sst_files_verified` also counts verified outputs of pending intents.
`wal_boundary` is the last commit sequence in the selected WAL, or `null`
when no transaction remains. The WAL counts cover all selected operations
and their key, value and range-end bytes, including transactions already
flushed to a table. Pending intents and unaccounted SSTs produce degraded
health. A retained table with a retirement record is accounted for.

The Rust verifier preserves `CompatibilityError` for unsupported metadata
encodings and `Corruption` for damaged checksums. Both map to CLI exit 4
under schema version 1. A failed storage read or SST directory listing
returns a storage error. A missing SST directory is valid when the manifest
names no SSTs.

## JSON schema version 1

Every JSON success and error object has an integer `schema_version` field.
Every object also has `verification_scope: "local_path"` to identify the
coverage of the path-only CLI.
Version 1 success objects keep report fields at the top level:

```json
{
  "schema_version": 1,
  "verification_scope": "local_path",
  "manifest_epoch": 1,
  "manifest_files_verified": 1,
  "sst_files_verified": 1,
  "bytes_verified": 437,
  "data_blocks_verified": 1,
  "wal_boundary": null,
  "wal_recovery_records_replayed": 0,
  "wal_recovery_bytes_replayed": 0,
  "intent_entries_loaded": 0,
  "authoritative": true,
  "health": "Healthy"
}
```

The report fields describe the manifest epoch and files checked, bytes and
blocks verified, WAL boundary and replay counts, loaded intent count, whether
the pass covered authoritative storage, and the resulting engine health.
`health` is one of `Healthy`, `Degraded`, `SalvageMode`, `WriteStalled`, or
`Corrupt`. The `authoritative` field describes the storage coverage of the
verification pass. It is separate from the health indicator. Cloud-backed
checks require the open-engine verifier and its storage configuration.

A local database that was used before but has lost its WAL is an error of kind
`corruption` with exit code 4, not a healthy database with nothing to replay.
See [The WAL is lost](troubleshooting.md#the-wal-is-lost) for the way out.

Errors use this version 1 shape:

```json
{
  "schema_version": 1,
  "verification_scope": "local_path",
  "status": "error",
  "error_kind": "corruption",
  "message": "Compatibility error: unsupported on-disk format version"
}
```

`error_kind` is one of `usage`, `storage`, `corruption`, or `internal`.
Messages are diagnostic text; automation should branch on `schema_version`,
`status`, `error_kind`, and the process exit code rather than matching message
text. With `--json`, both reports and errors are written to standard output and
standard error is empty.

The CLI JSON contract is separate from the Rust `StorageVerificationReport`
type. The Rust type's `Serialize` implementation is not a versioned wire
format. In schema version 1, adding fields is additive and consumers should
ignore unknown fields. Renaming or removing fields, changing field types or
meanings, or changing the error object requires a new schema version. The
process exit-code mapping is a separate stable contract:

| Exit code | Meaning |
|---:|---|
| 0 | The verification report is healthy. |
| 1 | The report is degraded, in salvage mode, or write-stalled; or verification stopped on a retryable/backpressure condition. |
| 2 | The command or arguments are invalid. |
| 3 | The path or required storage data is inaccessible, missing, transiently unavailable, or fenced. |
| 4 | The report health is `Corrupt`, or storage is corrupt or uses an incompatible persisted format. |
| 5 | An unexpected internal defect prevented verification. |

When verification completes with a health report, JSON contains the report,
including when its `health` is `Corrupt` and the exit code is 4. When parsing
arguments or verifying storage fails, JSON contains the error object.

## Read-only FORMAT 11 salvage

Run `midge salvage --json <db-path>` on a stable local copy. Keep the output
outside the database and protect it like the database itself. It contains
raw keys and values, including expired and deleted data. The command reads
selected WAL segments and the live V6 tables named in the same manifest.
It skips proposed outputs from pending intents, retired tables and unrelated
files. It never acquires a lease, repairs the store or chooses files by name.

The command requires a valid local claim, FORMAT marker, ROOT, WAL history
index and catalog. If the catalog is unavailable, use
`midge salvage --json --wal-only <db-path>` to export just the selected WAL.
That mode cannot recover records that only survive in tables.

Output is JSON Lines, separate from the verification report. Each `record`
line identifies its database, selected byte end and digest, family, sequence,
operation and expiry. Keys, values and range ends are hexadecimal. A `wal`
source gives the segment and transaction boundaries. An `sst` source gives
the table UUID. Physical table records retain no transaction boundaries.
The same operation may appear in both sources. Visibility is always unknown.
A later operation, table, family drop or expiration can supersede any record.

At a broken transaction the command omits that entire transaction and the
rest of its segment. Missing segments, damaged headers and unexplained
digest mismatches cause omission of the full selected extent. An `omitted`
line gives the reason and byte range from `start` inclusive to `end`
exclusive. Later segments must independently match their selected predecessor.

The command checks the selected digest and verifies the entire table before
exporting its first record. A missing or damaged table produces one `omitted`
line for the full selected extent. This includes a table whose only damage is
in a deletion page. A value from another file may still be hidden by a lost
deletion.

**Discard the stream unless it ends with a `summary` line.** A completed
export exits 0 for no omissions or 4 for reported omissions. An `error`
line or a missing summary means the pass failed. The summary includes
`wal_only`, a physical record count and the number of omitted extents.
Even a complete export can omit retired history and cannot establish a
consistent database snapshot.
