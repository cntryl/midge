# Cloud setup

Cloud-backed storage is a supported pre-1.0 capability. Midge continuously
qualifies its provider protocol paths and engine recovery behavior through the
Sqrzl multi-provider emulator. Pre-1.0 means that APIs, persisted formats, and
operational guidance can still evolve; it does not mean the cloud path is
experimental.

Operators must validate deployment-specific credentials, IAM, network policy,
provider configuration, quotas, and workload capacity. See the canonical
[cloud qualification policy](../development/cloud-qualification-policy.md).

## Feature selection

Use the provider feature required by the build (`cloud-aws`, `cloud-azure`,
`cloud-gcp`, or `cloud-oci`) and enable `cloud-common` when composing a custom
feature set. The default feature set currently includes the cloud integrations.
`CloudSimulated` needs no external provider and is backed by local filesystem
state, so it is suitable for deterministic tests rather than service
qualification.

`cloud-oci` owns `OciObjectStorageConfig`. Midge derives OCI's commercial-realm
S3-compatible endpoint from its namespace and region. For government,
sovereign, or dedicated realms, set the realm-specific S3 Compatibility API
origin with `OciObjectStorageConfig::with_endpoint`. OCI uses the shared S3
protocol implementation while retaining OCI-specific validation and diagnostics.

## Configuration

Construct `CloudProviderConfig` with the provider-specific public credential
source types. Prefer environment, shared-profile, workload-identity, or the
provider's documented default chain over putting secrets in source. Midge does
not manage secret rotation, a secret store, IAM policy, or network access.
Errors and logs name a failed request by its method, host and object path. They
leave out the URL query, which carries an Azure SAS token.
Temporary credentials are refreshed in the background during their last five
minutes. If that fails, Midge logs a warning, keeps using the current ones until
they expire, and tries again after 30 seconds.
Never commit credentials or place them in a checked-in example.

### Azure protocol version

Midge pins Azure Blob operations to `2026-10-06`. Shared Key, OAuth and managed
identity requests send that `x-ms-version`. SAS requests select it through
`api-version`; the signed `sv`, permissions and encoded signature remain
unchanged. An older `api-version` embedded in a SAS is replaced by Midge's pin.

The [Azure versioning documentation](https://learn.microsoft.com/en-us/rest/api/storageservices/versioning-for-the-azure-storage-services)
lists `2026-10-06` as the GA SDK default, with a small number of tenants in
`useast2euap` and `uscentraleuap` still limited to `2026-04-06` at the
2026-10-24 review. Verify service-version support for the target account;
Midge does not silently downgrade the protocol after a failed request.

Qualify the selected version in a dedicated test prefix using authenticated
writes and reads, conditional create, matching and stale ETags, conditional
deletion, and engine recovery after local cache loss. A successful HEAD or
read-only preflight alone does not establish those properties. Local signer
tests and Sqrzl qualification exercise the modeled contracts; deployment
credentials, permissions and live Azure acceptance need separate evidence.

The recommended deployment uses one bucket or container and one database
prefix. Midge keeps WAL, SST, metadata, and lease keys beneath that prefix.
Object versioning is required on S3-compatible and Azure table storage; see
[object versioning and lifecycle rules](#object-versioning-and-lifecycle-rules).
Use a multi-location topology only when separate IAM, ownership, or lifecycle
boundaries are operationally valuable.

```rust,no_run
# use cntryl_midge::{CloudProviderConfig, CloudStorageLocation, OpenOptions};
let location = CloudStorageLocation::new(
    CloudProviderConfig::aws_s3("midge-data", "us-east-1"),
    "database-a",
);
let options = OpenOptions::cloud("/var/lib/midge-cache", location)
    .local_storage_budget(20 * 1024 * 1024 * 1024)
    .build()?;
# Ok::<(), cntryl_midge::MidgeError>(())
```

`OpenOptions::build` automatically validates names, endpoints, credential
pairings, and prefixes without reading environment variables or credential
files and without making network requests. Before deployment, explicitly call
`location.preflight(CloudPreflightOptions::default())` (or preflight the full
topology). Preflight resolves the production backend, lists the namespace, and,
when an object exists, performs HEAD plus a zero- or one-byte bounded GET. Its
serializable report is redacted and distinguishes structural validity,
deployment readiness, and complete read verification. An empty namespace can
be ready but cannot be fully verified.

Preflight is deliberately read-only. It does not prove PUT, conditional-write,
fencing, CAS, or DELETE permission or semantics; Sqrzl qualification remains
authoritative for those behaviors.

The shared location contains `NAMESPACE`, `midge_primary_lease.json`, `roots/`,
`wal/`, `sst/`, and the `MANIFEST-`, `INTENTS-` and `HISTORY-` objects. The
[format document](../development/format-compatibility.md#cloud-objects)
describes each one. Keep all of them: the control object names one exact state,
and Midge refuses to open if any part of it is missing or changed. Take the
original writer out of service before routing traffic to a restored namespace,
which has its own lease.

`midge_primary_lease.json` holds both the writer lease and the selected state,
and is replaced only conditionally. A writer that lost its lease therefore
cannot publish.

Midge does not open a cloud database of an earlier format. Follow the
[migration guide](migration-guide.md) to export it with the old binary and
import it into a **new, empty database prefix** with a new local cache. Retain
the original prefix as the rollback copy, and do not copy objects from it.

For advanced routing, start with `CloudStorageTopology::new(shared)`, override
individual locations with `with_wal`, `with_sst`, or `with_control`, and pass
the result to `OpenOptions::cloud_multi`.

Choose the acknowledgment boundary on each commit. `buffered()` returns after
WAL append and visibility for replayable work. `strict()` waits for cloud
publication.
See the [transaction durability contract](../user-guides/transaction-durability-contract.md)
for recovery guarantees.

## Cloud request volume

Each upload asks the provider to prove what it stored, and keeps the stored
identity from the response:

| Provider | Upload check | Identity |
|---|---|---|
| AWS S3 | `x-amz-checksum-crc32c`, validated by S3 | `ETag` |
| Azure Blob | `Content-MD5`, validated by Put Blob | `ETag` |
| GCS (JSON and XML) | CRC32C GCS computes over the stored object | generation |
| S3-compatible, OCI | opt-in, see below | `ETag` |

A checksum that names other bytes fails the upload. A response without a
checksum falls back to a verified readback.

Each published WAL segment uploads the segment, a history page and a new root,
and then replaces the control object. Midge also reads new objects back to
record their exact versions. Deletion of replaced objects is batched and adds
its own requests, as do startup, lease renewal, flushes and compaction.

A flush uploads its rows a second time, as an SST. With an upload checksum, it
reads back only the last 4 KiB of that SST. Without one, it downloads the SST
once to verify it. A flush also compares its rows with the WAL segments it
replaces. It reads them from the local disk while free space within the
configured limits allows keeping them, and downloads the others. A writer that
took over from another process downloads the segments it inherited. Compaction
downloads its input SSTs.

Generic S3-compatible endpoints and OCI keep verified readback by default,
because an endpoint may echo `x-amz-checksum-crc32c` without validating it.
After confirming an endpoint rejects a PUT whose body does not match that
header, enable receipts with `S3CompatibleConfig::with_checksum_receipts(true)`
or `OciObjectStorageConfig::with_checksum_receipts(true)`.

When the provider requires a whole-object upload, Midge can split one memtable
flush across several SSTs so each upload fits its memory allowance. If a single
record exceeds that allowance, the flush reports `ResourceLimit` and retains
its source. For already logged data, reopen with a larger memory budget or
enable multipart checksum receipts on a provider that supports them.

A writer stops when its lease window ends by its own clock. The conditional
replacement of the control object rejects a writer that another one superseded.

The default WAL seal delay remains 500 ms, with size and write-count limits
also triggering seals.

## Object versioning and lifecycle rules

Provider lifecycle policy is bucket/container provisioning, not a Midge data
plane operation. Object versioning is not optional, because Midge selects each
SST by a version that can never name other bytes:

| Provider | Version Midge records | Required setting |
| --- | --- | --- |
| S3 and compatible | Version ID | Enable bucket versioning before the first open. |
| Azure Blob | Blob version ID | Enable blob versioning before the first open. |
| GCS | Object generation | None. Every object has a generation. |

The first open of a database fails with `NotSupported` if table storage returns
no immutable version. It leaves the prefix empty, so the same open succeeds
once versioning is enabled. Do not suspend versioning later: flushes then fail
with the same error, and the WAL grows until writes stall.

Versioning keeps every overwritten and deleted object until a lifecycle rule
removes it. Midge exposes stable suffixes through `CloudObjectLayout` so
provisioning can bound cleanup of noncurrent versions. Disable GCS soft delete and Azure
Blob soft delete for the Midge location; otherwise deleted objects continue to
consume storage until the provider retention period expires. GCS enables soft
delete with a seven-day retention period on new buckets by default, unless an
organization policy or explicit bucket setting changes it.

Native AWS configuration uses virtual-hosted HTTPS endpoints for ordinary
bucket names. Because standard wildcard certificates do not match dotted
bucket names, Midge automatically uses AWS path-style addressing for them. S3 Express
directory buckets, access-point ARNs, and their specialized endpoints are not
supported by `CloudProviderConfig::aws_s3`.

### S3 permissions

Allow the writer these actions on the database prefix:

| Action | Used for |
| --- | --- |
| `s3:GetObject` | Reads, recovery and verification |
| `s3:PutObject`, `s3:AbortMultipartUpload` | Uploads |
| `s3:DeleteObject` | Removal of replaced objects |

Without `s3:DeleteObject`, every replaced WAL segment and SST stays in the
bucket. Allow `s3:ListBucket` on the bucket too. Creating a database lists its
prefix, and without this permission S3 answers 403 instead of 404 for an object
that does not exist.

A deletion on a versioned bucket only adds a delete marker. The bytes stay, and
are billed, until the lifecycle rule below removes the noncurrent version. So a
bucket without that rule grows by everything the database ever wrote.

### S3 versioning and lifecycle

Midge and AWS Backup both require bucket versioning. For first-time enablement on an existing
bucket, stop its writers so Midge lease renewals and background deletes pause.
Allow [15 minutes for propagation][aws-enable-versioning] before resuming
writes or deletes. Use the [backup and restore guide](../user-guides/backup-and-restore.md#aws-backup-for-s3)
to choose and verify a recovery policy.

Keep current Midge objects readable for as long as Midge needs them. Apply
age-based expiration exclusively to **noncurrent** versions. The clock starts
when an object is overwritten or deleted. This protects current WAL, SST,
metadata, and fencing state even when those objects have old creation dates.

| Keys under the database prefix | Noncurrent retention |
| --- | --- |
| `wal/`, `sst/`, `roots/`, `MANIFEST-`, `INTENTS-`, `HISTORY-` | Start with seven days if a week of object history is useful. Use age alone. A minimum number of newer versions can leave the only data version of a retired key in storage indefinitely. |
| `midge_primary_lease.json` | Use a shorter window, such as one day, when the backup vault supplies the longer recovery window. At a 10-second renewal interval, one writer produces about 8,640 lease versions per day. |

Enable **expired object delete marker** cleanup so S3 removes a marker after
the underlying versions are gone. Use a separate action for abandoned multipart
uploads. Lifecycle acts asynchronously, so a days-based rule sets eligibility
and allows the live version inventory to exceed a simple daily count estimate.
Track noncurrent bytes, versions per key, and delete marker counts separately
from the live database size. See the [S3 lifecycle rules][aws-lifecycle].

### WAL authority and retirement

An uploaded segment is part of the database only after the control object
selects a root whose history names it. Any other object is ignored. A segment
retires when a published flush covers every transaction in it. Midge then
publishes a root without the segment, and deletes it later. It deletes only
the exact object version that it retired, after a check of the digest and of its
own lease. Whenever a check fails or gets no answer, the object stays.

This includes what an earlier writer left: the segments, tables and selection
metadata that the writer which replaced it no longer needs. The replaced writer
is fenced, so its reads fail with `MidgeError::Fenced`.

The list of objects to delete is kept in memory. After a crash, objects that
were waiting for deletion, or were uploaded but not yet selected, stay in the
bucket. They are never read. Usually they are what was replaced shortly before
the crash, but while deletions are refused or a long backup runs, the list
grows, and a crash then leaves all of it. A provider that refuses deletions does
not stop the database: Midge logs a warning and tries a few refused objects
again after waits that grow to a minute. Treat that warning as a fault to fix.

A backup that was still copying when another writer took over can fail for this
reason. It returns `MidgeError::Fenced` and publishes no backup at the
destination. The database is not damaged: run the backup again from the new
writer.

A writer remembers only in memory what it has still to delete. Segments that
were retired just before it crashed can remain in the bucket. Midge never
deletes an object that it finds by listing.

## Qualification

The repository uses Sqrzl as the authoritative, self-contained environment for
continuous provider qualification. Scheduled and release workflows run
provider operations plus engine cache-loss and restart recovery through its S3,
Azure, and GCS front doors. Once explicitly selected, an unreachable emulator
fails qualification rather than silently skipping it.

Manual real-cloud integration testing validates Sqrzl fidelity and
deployment-specific assumptions. When it exposes a provider difference, that
behavior should be reproduced in Sqrzl and retained as a Midge regression test.
Live cloud credentials are deliberately not required for ordinary repository CI.
Before production use, test the selected lifecycle rules,
writer takeover, WAL pruning, and compaction in a versioned test bucket.

A Sqrzl pass is evidence for the protocol paths and failure scenarios it models;
it is not evidence for a deployment's provider availability, IAM, quotas,
lifecycle configuration, network policy, or production capacity. Validate those
environmental conditions with the feature flags and configuration intended for
deployment.

If the local cache is lost, recovery depends on the remote WAL/manifest state
and the qualified provider path. Preserve remaining evidence and inspect the
recovery error; do not remove database files as a generic fix.

See the [durability contract](../user-guides/transaction-durability-contract.md)
and [operator runbook](operator-runbook.md).

[aws-enable-versioning]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/manage-versioning-examples.html
[aws-lifecycle]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html
