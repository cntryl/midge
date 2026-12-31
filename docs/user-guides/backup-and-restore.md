# Backup and restore

Use Midge's backup directory APIs for local and `CloudSimulated` databases.
For provider-backed S3 deployments, see [AWS Backup for S3](#aws-backup-for-s3).

## Local and simulated cloud

Midge can capture a versioned backup directory from a local or
`CloudSimulated` engine. The capture briefly pauses mutations while it syncs
the current WAL and pins the durable file set. It copies and checksums the
files after releasing that barrier, so the full backup duration does not hold
the write pause. A backup contains exactly the files that the selected root
names. Unreferenced files in the database directory are not captured, and a
missing or damaged selected file fails the backup.

Before capture, flush every family with pending `best_effort()` writes.
Those writes skip the WAL, so a later logged commit can advance the sequence
past them. If a live family still has an unflushed write, `backup_to` returns
`MidgeError::WriteStall` with its ID before publishing an artifact. Call
`engine.flush_cf(&family)` and retry. Logged writes can remain in the WAL.
For a complete cut during a migration, pause application writers until capture
has succeeded.

```rust,no_run
use cntryl_midge::{Engine, OpenOptions};
use std::time::Duration;

let engine = Engine::open(OpenOptions::local("./data").build()?)?;
let inventory = engine.backup_to("./backups/run-001", Duration::from_secs(30))?;
println!("captured through sequence {}", inventory.durability_frontier);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The destination must be new and outside the source database tree. Existing
symlink aliases and relative paths are resolved before this check. Publication
atomically refuses an existing destination, including one created during capture.
An artifact written by Midge v0.12.0 contains a binary `CUT` marker and the
selected FORMAT 12 files. A local artifact keeps the files at its root. A
`CloudSimulated` artifact keeps the selected cloud objects under
`cloud_store/`. `backup_to` returns a `BackupManifest` containing inventory
schema version 2, database format 12, the capture frontier, engine version,
storage kind, and each file's size and CRC32C. Copy the complete directory as
one unit and retain it until the backup is no longer needed.

Restore accepts only a new target outside the artifact tree and a matching
storage kind. Each attempt uses its own staging directory. If the process aborts
before publication, retry the same artifact; abandoned or foreign stages do not
block the retry and are retained. Ordinary failures clean up only their own stage.
The final publication atomically refuses replacement of an existing target.
It validates
the inventory, all object paths and checksums, and strict database storage
state in a staging directory before publishing that directory. Open the
restored database normally afterward; startup obtains a new writer lease and
does not reuse lease state from the source.

```rust,no_run
# use cntryl_midge::{Engine, OpenOptions};
let options = OpenOptions::local("./restored").build()?;
Engine::restore_backup("./backups/run-001", options)?;
let restored = Engine::open(OpenOptions::local("./restored").build()?)?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

The directory API supports local and `CloudSimulated` databases.
A `CloudSimulated` backup can be restored only to a `CloudSimulated` target.
Opening the restored database recreates its private cache from the selected
cloud state. A checksum error, missing object, unsupported artifact version, or failed
strict verification rejects the restore before the target becomes visible.
Artifacts of an earlier database format return `MidgeError::CompatibilityError`.
Preserve such an artifact and restore it with the release that wrote it.

## AWS Backup for S3

AWS Backup captures S3 objects in a backup vault. Qualify the restore with the
engine version, database format, and application build you deploy. A recovery
point must include every object under the database prefix: `NAMESPACE`,
`midge_primary_lease.json`, `roots/`, the `MANIFEST-`, `INTENTS-` and
`HISTORY-` objects, `wal/` and `sst/`.
Keep the database in one bucket where practical. With separate control, WAL,
or SST buckets, establish and verify a common recovery point across them
before relying on the backup.

### Choose a recovery window

The source bucket already has versioning enabled, because Midge requires it.
Follow the
[S3 lifecycle guidance](../operations/cloud-setup.md#s3-versioning-and-lifecycle).
S3 noncurrent-version retention controls how long earlier object versions stay
in the source bucket. The backup plan independently controls how long
recovery points stay in the vault.

| Goal | AWS Backup configuration |
| --- | --- |
| A dated recovery point each day | Schedule a daily snapshot rule. Set vault retention to the time you want to keep those points, for example 30 days. Periodic-only backups scan the bucket on each run. The first backup is full and later backups store changes incrementally. |
| Select a timestamp within the last seven days | Create a single backup rule for the bucket. Select **Enable continuous backups for supported resources** and set **Total retention period** to seven days. Keep S3 notifications to EventBridge enabled. |
| Seven days of timestamp selection plus older dated points | Use the continuous rule and a daily snapshot rule in the same vault. |

With daily snapshots, a failed or delayed job can leave the most recent
usable recovery point more than a day old. For a seven-day continuous window,
monitor the oldest and latest restorable times after the initial backup
completes. AWS documents second-level timestamp
selection and about 15 minutes of lag at the newest end of the S3 window.
AWS Backup can fall back to snapshots if continuous backup fails. Use
[vault notifications][aws-backup-notifications] for failed or expired backup
jobs, interrupted continuous backups, failed restore jobs, and S3 object
failures. Check each bucket's recovery point freshness so a missed job or a stale
continuous window triggers an alert even when no failure event arrives.
Cross-Region and cross-account copies of continuous recovery points restore as
dated snapshots. See [AWS backup rule settings][aws-backup-rules],
[S3 backup types][aws-s3-backups], and [point-in-time recovery][aws-pitr].

AWS Backup can capture earlier versions and delete markers that remain in the
source. Budget for backup storage and requests separately from live S3
storage. AWS applies a minimum billable backup size to small objects and delete
markers, so the live byte count alone can miss the cost of frequent lease
rewrites and small metadata objects. See [AWS Backup pricing][aws-backup-pricing].

### Restore and verify

For a point-in-time drill, wait for a `cloud_strict` commit to succeed and
record a UTC cutoff after that acknowledgement. Submit a second
`cloud_strict` commit for a different key after the cutoff. Wait for the
cutoff to enter the available recovery window.

1. Choose a completed snapshot or a timestamp within the continuous recovery
   window. In **AWS Backup → Protected resources**, open the bucket's recovery
   point and choose **Restore**. Select **Restore entire bucket** and the
   default latest version of each object at the selected recovery point.
   Restore into a new, empty, versioned bucket in the recovery point's Region.
   AWS Backup can skip occupied keys, so an in-place restore can mix states.
   See the [AWS S3 restore procedure][aws-s3-restore].
2. Check the restore job details for skipped or failed objects. Provision the
   destination permissions, encryption configuration, and lifecycle separately.
   Keep the database's original object prefix and use an empty local cache.
3. Keep the restored bucket isolated. Configure source options for that bucket
   and destination options for a separate, empty prefix on versioned storage.
   Call `Engine::restore_provider_backup(&source, &destination, timeout)`.
   Midge verifies the selected object bytes and publishes a selection bound to
   the new object versions. If the source contains a writer lease, wait until
   it expires. After a failed attempt, choose a fresh destination prefix.
4. Open the destination using its configured empty cache and verify known
   application records at the selected point.
   For the drill, verify that the first key is present and the second absent.
   The requested cutoff describes S3 state, so writes that only reached the
   local cache may be missing.
5. Record the recovered data boundary and the time to application readiness.
   Before a live cutover, take the original writer out of service and verify
   the restored deployment's data and readiness. The restored namespace has
   an independent writer lease. Reconcile external consumer positions and
   work that may be replayed before resuming them.

[aws-backup-rules]: https://docs.aws.amazon.com/aws-backup/latest/devguide/plan-options-and-configuration.html
[aws-s3-backups]: https://docs.aws.amazon.com/aws-backup/latest/devguide/s3-backups.html
[aws-pitr]: https://docs.aws.amazon.com/aws-backup/latest/devguide/point-in-time-recovery.html
[aws-backup-pricing]: https://aws.amazon.com/backup/pricing/
[aws-backup-notifications]: https://docs.aws.amazon.com/aws-backup/latest/devguide/backup-notifications.html
[aws-s3-restore]: https://docs.aws.amazon.com/aws-backup/latest/devguide/restoring-s3.html
