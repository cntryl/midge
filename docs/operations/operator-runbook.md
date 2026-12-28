# Midge operator runbook

Midge is an embedded, single-process Rust LSM engine. This checklist covers
local and cloud-backed operation in controlled deployments.

## Before opening a database

- Use a dedicated database path with stable ownership and enough free space.
- Choose `OpenOptions::local(path)` for local storage, or
  `OpenOptions::cloud_simulated(cache, bucket, prefix)` for filesystem-backed
  cloud behavior. Provider-backed cloud storage is supported pre-1.0,
  continuously qualified through Sqrzl, and requires the matching feature and
  deployment-specific provider configuration.
- Choose a `WriteOptions` policy for every transaction commit. Use `sync()` when
  the commit must survive a local process or machine crash after acknowledgement.
- Keep the database path private to one active engine writer. Midge is not a
  multi-process lock coordinator.
- Do not keep other files in the database directory. An open deletes nothing in
  a directory that held no database. In a directory that holds one, startup
  removes only what an interrupted run left under a name that Midge writes, for
  example `manifest.snapshot.json.tmp` or `txn/*.run`, and unreferenced files in
  its own `sst/` directory. Other files stay where they are.

## Normal operation

Keep the returned runtime, recovery, and storage-layout snapshots with the
operator logs when investigating an incident. Use `engine.flush_cf(...)` only
when an explicit flush is needed, and call `engine.shutdown(timeout)` during
orderly termination. A timeout or error is an operational event to investigate;
do not treat dropping the engine as an acknowledgement of shutdown.

## Recovery

On open, Midge validates metadata and replays recoverable WAL state according to
the configured `RecoveryPolicy`. Preserve the complete database directory and
its WAL when recovery reports an error. Copy it for diagnosis, record the exact
error, and use `StorageVerifier::verify_path` on a copy when verification is appropriate.
A local database whose WAL is gone does not open under `RecoveryPolicy::Strict`.
Put the original `wal/` directory back or restore a backup before you consider
salvage; see [The WAL is lost](../user-guides/troubleshooting.md#the-wal-is-lost).

Do not delete a database directory, WAL, manifest, or lock as a generic recovery
step.

If a database is intentionally disposable, stop all users, preserve a copy if
needed, and recreate it from the application's source of truth. That is a data
replacement procedure, not recovery.

## Storage verification

Use `midge verify --json <db-path>` for a read-only check of a local-mode
database directory. The command cannot access provider credentials or verify
remote cloud objects. For provider-backed storage, run the open-engine
`StorageVerifier::verify_storage(timeout)` with the configured engine and
interpret `authoritative: false` as a limit on the coverage of that pass. The
versioned report and exit-code meanings are documented in the
[storage verification guide](../user-guides/verification.md).

Verification does not repair a database. Preserve the full directory and WAL
before investigating an error, and run pre-upgrade and post-upgrade checks on a
separate copy before changing production traffic.

## Upgrade and rollback rehearsal

1. Pause application writes. Flush families with `best_effort()` data and
   record the last acknowledged sequence and representative application
   values. For a local or simulated cloud database, capture a backup and
   record its `durability_frontier`. For provider storage, preserve the
   corresponding control, WAL and SST objects at one recovery point.
2. Complete shutdown. Restore the backup to a separate empty destination
   and check the application values. For a local database, run
   `midge verify --json <db-path>` on the closed copy. Keep its schema
   version, health, manifest epoch and exit code with the rehearsal record.
3. Apply the [release-specific migration](migration-guide.md) to that copy.
   Check the format marker, read the original values, write a new key and
   verify it after a clean shutdown and restart. For cloud storage, use the
   configured verifier and test recovery with a fresh cache.
4. Rehearse rollback on a second destination. For a FORMAT 9 to FORMAT 10
   upgrade, restore the pre-upgrade backup. Check that the original values
   survived and the new key is absent. Record the recovery time and the
   writes the application must replay before moving traffic.

For exit 3, check storage access and retry verification. For exit 4, preserve
the copy and inspect the reported format or integrity failure. A compatible
reader is required for an unsupported version. A damaged copy needs a verified
recovery point. See [backup and restore](../user-guides/backup-and-restore.md).

## Lease loss and fencing

Midge is fail-closed on lease loss. Cloud transactions are invalidated:
new transactions, point reads, scan creation and existing lazy iterator advances
return `MidgeError::Fenced`; writes remain fenced as well. Readers check monotonic
lease expiry even before notification and recheck after blocking I/O. Remote SST
retention is not shared with the successor, which may reclaim old files.
Diagnostics and orderly shutdown remain available. Local and in-memory snapshot
reads retain their existing behavior. Configure `OpenOptionsBuilder::on_lease_loss` for an
exact-once process-local notification and begin orderly shutdown from the
application; the callback must not block the lease thread. Polling
`Engine::is_primary_lease_healthy` remains useful for health reporting.

The default wall-clock skew allowance is 15 seconds (half the 30-second lease
TTL). Increasing it delays legitimate takeover by the same amount; values over
one TTL are rejected.

A clean shutdown releases the lease, and the next open takes it at once. After a
crash, nothing proves that the old process is gone. Every open then returns
`MidgeError::LeaseHeld` until the TTL and the skew allowance have passed since
the last renewal, by default 45 seconds. This also holds for a container that
restarts with the same process ID and hostname: each opened engine has a holder
ID with a random part, so two containers never count as the same holder. Set a
shorter `lease_ttl` if a local database has to restart faster after a crash.

Filesystem mutation locks are intentionally never broken
automatically because an NFS/SMB rename already in flight cannot be cancelled.
If a process crashes while holding `.midge_leader.lock`, fence and stop every
possible writer, preserve the database, and remove the lock only as an explicit
operator recovery action. Never remove it merely because its timestamp is old.

Filesystem writer fencing requires exclusive locks that the filesystem releases
when the owning process exits. All hosts sharing a database must provide the
same lock service. Unsupported filesystems are rejected before lease publication.
The native lock file `.midge_writer_effect.v2.lock` is a permanent lock identity;
never unlink it during recovery, because another process may still hold its
inode locked.

The first native lock owner also persists a protocol marker at
`.midge_writer_effect.v2.fallback.lock`, preventing older create-new fallback
clients from entering a different lock protocol. This marker survives crashes
and is retained on clean shutdown. An existing legacy owner record, incomplete
marker, or unrecognized content fails closed immediately. Preserve that file
and stop and fence every possible writer before an operator removes it to allow
the native protocol to initialize. Its timestamp alone never authorizes removal.

## Cloud-specific notes

`cloud_async()` waits for local visibility and cache fsync. Cloud upload proceeds in
the background. On a same-cache restart, Midge merges and replays intact local
WAL with remote WAL before opening. This does not make `cloud_async()` durable
against local cache loss: `cloud_strict()` waits for the required cloud upload,
while an asynchronous write whose local bytes and unacknowledged upload are both
lost cannot be recovered. Test cache-loss and restart behavior with the exact
provider and feature set before relying on it.

See [cloud setup](cloud-setup.md), the [durability contract](../user-guides/transaction-durability-contract.md),
and [troubleshooting](../user-guides/troubleshooting.md) for bounded procedures.
