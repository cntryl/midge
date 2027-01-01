# Troubleshooting

Start by recording the Midge version, Rust toolchain, storage mode, feature
flags, options, and the complete error. Preserve the database path and WAL
before attempting recovery.

## Open or recovery failure

Stop competing processes and verify ownership, permissions, free space, and the
configured path. Copy the database for diagnosis. Use `StorageVerifier::verify_path` on
the copy when appropriate and inspect recovery metrics after a successful open.
Do not delete the directory, WAL, manifest, or lock as a generic recovery step.

`MidgeError::Io` represents an underlying I/O error. Other relevant variants
include `Corruption`, `RecoveryFailed`, `CompatibilityError`, `NoSpace`, and
`Fenced`. The variant and message determine the next investigation.

`MidgeError::Closed` means that this engine has stopped, normally because
`shutdown` completed. Stop polling the old engine or its metrics handle, and
open the database again if you still need it.

## The WAL is lost

An open of a local database, and `midge verify`, fail with `Corruption` and
`missing selected object WAL-...` when a WAL file that the database needs is
gone. The same error names a missing manifest, history or root file. Typical
causes are an incomplete copy and a cleanup job that removed files. Rows that
were acknowledged but not yet flushed to an SST are only in the WAL.

1. Close the database everywhere and keep a copy of its directory.
2. Put the missing file back from the original directory, or restore a backup.
   Then open the database as usual.
3. If the WAL cannot be found, keep the database closed and run the read-only
   `midge salvage --json <db-path>` command on a stable copy. It exports only
   data supported by the selected metadata and WAL evidence; it does not make
   the original database writable. See the [salvage instructions](verification.md#read-only-format-12-salvage).

Do not create an empty file or edit `ROOT` to get past the error. Every file is
checked against the length and digest in the root. A lost cloud cache is
different: the bucket holds all confirmed data, so a new cache directory opens
without the writes that were only acknowledged locally.

## Commit errors or stalls

Check whether the transaction is read-only, whether keys/ranges are valid, and
whether the conflict policy rejected a concurrent write. A `WriteStall` or
`ResourceLimit` carries a `reason()`. If `can_clear()` is true, apply
backpressure and inspect memory, flush, and compaction progress; otherwise the
same request cannot succeed. Do not decide from the message text.
`MidgeError::is_definite_refusal()` says when a failed commit left nothing that
can apply later. A timeout is not proof that the operation had
no effect. A configured runtime-response timeout includes the request kind and
request ID; use them with the relevant recovery and runtime snapshots. A later
`response received with no matching pending request` warning carries the same
kind, configured timeout, response variant, and timing context while its bounded
diagnostic tombstone survives.

## Cloud problems

Confirm the provider feature, endpoint, credential source, prefix, local cache,
and network access. Reproduce with `CloudSimulated` first, then run the Sqrzl or
provider qualification suite. `cloud_async` and `cloud_strict` have different
acknowledgement boundaries; consult the [durability contract](transaction-durability-contract.md).

## Logging and evidence

Midge uses the `tracing` ecosystem. Configure the application's subscriber and
retain logs with runtime/recovery/storage-layout snapshots. The crate does not
require a particular global logging initializer.
