# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and version numbers use [Semantic Versioning](https://semver.org/spec/v2.0.0.html) formatting.

Compatibility expectations for pre-1.0 releases are defined in [docs/development/stability-policy.md](docs/development/stability-policy.md).

## [Unreleased]

### Fixed

- A cloud database whose provider keeps refusing to publish no longer repeats
  the whole publication every second and leaves files behind each time. The
  waits double up to 30 seconds, or 5 seconds while a caller waits for the
  upload, and files that were certainly never published are deleted (#1614).
- `shutdown` no longer reports `Fenced` when deleting old cloud files takes
  longer than the writer's lease (#1615).
- An SST whose upload succeeded but whose check failed is deleted before the
  next one is uploaded, instead of staying in the bucket (#1616).
- Reopening a cloud database while its previous writer is still closing reports
  `LeaseHeld`, which a caller can retry. It could report `Corruption`, `Fenced`
  or an I/O error for an undamaged database (#1615).
- A cloud flush no longer downloads the SST it just uploaded when the provider
  confirmed its checksum, and downloads it once instead of twice otherwise. It
  also checks its rows against the writer's own copy of the WAL instead of
  downloading it again (#1613).

## [0.13.0]

### Added

- `Transaction::submit` hands a commit to the engine and returns a
  `CommitHandle` without waiting. One thread can have many commits in flight,
  sharing syncs and uploads; those of one column family are applied in the
  order submitted. Dropping the handle cancels nothing. At most 1024 submitted
  commits may be unanswered (#1583).
- `CommitHandle::on_answer(callback)` calls back once when the commit has its
  answer, so one thread can wait for many commits and other work without
  polling (#1605). A submitted commit has a `midge.commit` span like any other,
  which ends with that answer (#1607).
- `WriteOptions::with_admission_timeout(duration)` lets a commit wait for room
  instead of failing at once. It is applied without a second attempt when room
  appears in time, and otherwise returns the usual `WriteStall`, with nothing of
  it left to apply. Waiting commits of one column family do not hold up others
  (#1582).
- `Transaction::staged_bytes()` and `Engine::max_transaction_bytes()`. A
  transaction within the limit is never refused for its size, so a bulk writer
  can split its work before a commit fails (#1585).
- `Engine::settle_commits(cf_id, timeout)` waits until every commit of a column
  family that the engine accepted before the call was applied or refused. It
  writes nothing and also works while writes are stalled (#1584).
- The API guide says which calls block, and shows how to stream a scan and commit
  from async code, with a tested example (#1593).

### Changed

- Breaking: `WriteOptions` has three levels that mean the same on every storage
  and say when a write becomes safe: `strict()`, `buffered()` and
  `best_effort()`. `sync()` and `cloud_strict()` are now `strict()`,
  `cloud_buffered()` is now `buffered()`, and `cloud_async()` has no exact
  successor. `DurabilityPolicy` and the `is_*` methods are gone, and metric
  labels follow the new names (#1591). See the
  [migration guide](docs/operations/migration-guide.md).
- Breaking: `Transaction::commit` returns the commit's sequence, and
  `commit_with_sequence` is gone (#1594).
- Breaking: fewer settings. `operation_timeout` replaces
  `runtime_response_timeout` and `storage_io_timeout`, a memtable is flushed
  when it reaches its size limit, and Midge derives its compaction, flush,
  backpressure, seal and clock settings itself. `workload` and
  `WorkloadProfile` are gone; `Goal` covers them. The traits `EngineApi`,
  `EngineAdministration`, `TransactionConditions`, `DynEngine`,
  `DynTransaction` and the type `ErasedEngine` are gone (#1594). See the
  [migration guide](docs/operations/migration-guide.md).
- Breaking: `MidgeError::WriteStall` and `MidgeError::ResourceLimit` carry a
  value with a reason instead of a `String` (#1581). `Display` text is
  unchanged. See the [migration guide](docs/operations/migration-guide.md).
- `MidgeError::is_definite_refusal()` says when a failed commit left nothing
  that can apply later.
- Buffered local commits continue while a batched WAL sync runs (#1554). Until
  that sync completes, a crash can also lose up to 4 MiB of later buffered
  writes, plus the transaction that crosses the limit. `strict()` is not affected.
- A backup on a replaced cloud writer can fail with `Fenced`, because the new
  writer may delete WAL that the backup still needs (#1548).
- A backup on a replaced local writer can fail, because the new writer may
  delete SSTs, WAL and metadata that the backup still needs. Nothing can be
  restored from the failed copy (#1564).
- Shutdown can wait for a running cloud flush for about the
  operation timeout, within the caller's own budget (#1561).
- Update `lz4_flex` to 1.0 and refresh the locked dependencies, including Tokio,
  `reqwest` and `thiserror`. The on-disk format is unchanged: both `lz4_flex`
  versions read each other's blocks.

### Fixed

- Cloud objects whose deletion is refused are tried again a few at a time, after
  waits that grow to a minute, until one is deleted. Before, a provider that
  refused deletions was sent hundreds of requests a second for as long as the
  database was open. The log now says why objects stay.
- A cloud flush that keeps failing is retried after up to 30 seconds instead of
  every second, and sooner when uploads work again, a caller waits for it, or
  the engine shuts down. A flush or compaction that certainly was not published
  deletes the SSTs it uploaded. Before, a lasting failure could add an SST to
  the bucket every second.
- Cloud compaction can finish when the local disk budget is small compared with
  the data it merges: it writes several smaller SSTs instead. Before, L0 stayed
  full and writes stopped.
- A scan of a remote SST keeps its read-ahead window across index pages, so it
  no longer downloads the same bytes several times (#1602).
- `Transaction::batch_get_bounded` needs about as many cloud requests as
  `batch_get` in well-chosen groups, and reads a smaller group instead of
  failing when large values follow small ones on a small memory budget (#1603).
  When values suddenly get larger it can read some rows past the limit, which
  it does not return.
- Cloud writes no longer stop for good after a slow upload on a small memory
  budget, and a database left in that state opens again (#1601). While an upload
  is slow, the log continues in new segments that are small enough to upload,
  and a segment that is already too large is uploaded with less memory.
- A shortage of memory right after a flush, compaction or family change was
  published no longer stops the engine with "foreign private cache", "cloud
  control worker stopped" or "a committed publication has no read view". Flushes
  also proceed while open transactions hold the remaining memory (#1601).
- When a cloud writer does stop, later errors include the reason (#1601).
- A cloud commit no longer fails with `Busy` when it needs more sequence numbers
  while the upload thread is occupied. It keeps its place and waits (#1601).
- A large buffered transaction with long keys no longer stops the WAL when memory
  runs out partway through. Its memory is reserved before the first write (#1601).
- The latest commit span of each column family, and its ancestors, are exported
  when they end instead of after that family's next flush (#1586). The flush
  still links to it, but no longer through a subscriber without OpenTelemetry
  context.
- In-memory databases free the memory of deleted, range-deleted and expired
  keys. Under memtable pressure they copy the live rows into a new memtable, so
  writes no longer stall for good with almost nothing live (#1588).
- An open transaction no longer keeps that memory either, so
  `wait_for_write_stall_clear` reports room while its caller holds the
  transaction that it is about to commit (#1599).
- A cloud write stall for local disk space is reported clear only when the
  refused commit fits in full, its WAL record included. Before, a retry could be
  refused again (#1596).
- A cloud read no longer downloads a range again when the local disk cache
  already holds it in several neighbouring pieces, such as a batch over pages
  that were read one at a time (#1589).
- Builds with `cloud-common` but no provider feature compile again, including
  `--features telemetry` without default features. Opening a cloud store there
  fails with the error naming the provider feature to enable (#1590).
- An idle transaction no longer stops writes in every column family. When a
  flush publishes, open transactions read its table instead of the memtable,
  with the same rows, and the memtable is freed. An iterator that is already
  open still keeps its memtable (#1580).
- Local databases delete the SSTs, WAL and metadata of earlier writers once
  they are replaced. Before, every restart left files behind for good. On the
  next open they also delete SSTs that earlier versions left, if the catalog
  still lists them (at most 1,024). Leftover WAL segments and metadata files
  from those versions stay on disk (#1564).
- Replaced local SSTs are hashed on a worker thread before deletion, so commits
  do not wait for it (#1564).
- A cloud flush or compaction is selected with one control change instead of
  two, and metadata is not downloaded again after the provider confirms it. A
  failure before that change no longer stops the writer (#1565).
- A local flush or compaction replaces ROOT once instead of twice, which removes
  a round of disk syncs from each (#1566).
- Buffered local commits continue while a flush syncs and seals its WAL. They go
  to the next WAL segment, under the same 4 MiB limit as during a batched sync
  (#1566).
- A small local flush no longer gets much slower as the database grows. Flushes
  read retained WAL segments again once more than about 350 had built up, and
  every catalog edit encoded each table entry several times (#1576).
- `batch_get_bounded` combines storage reads of neighbouring keys as `batch_get`
  does, instead of reading one key at a time (#1567).
- Cloud writers delete replaced roots and WAL history without waiting for a
  flush, and delete what an earlier writer left behind (#1547, #1548).
- Cloud flush publication has its own storage budget, and an SST above the
  upload limit is no longer built in full first (#1561).
- A strict cloud commit no longer downloads the segment that it uploaded.
- An empty `strict()` commit on cloud storage waits until every earlier logged
  commit is uploaded. Before, it returned at once (#1591).
- Finished SSTs and retired WAL segments are hashed on worker threads (#1551).
- A commit is not refused for memory that only its own snapshot holds (#1536).
- Point reads, commits and SST writes make fewer allocations (#1489).
- A commit with conflict checks, assertions or inserts no longer waits for the
  publication turn of a running flush or compaction (#1587). Like any commit, it
  can still wait while a cloud catalog write is slow.

### Known risks

- On local storage, WAL appends are about ten times slower while a sync runs.
- Opening a local database reads every SST in full, so a large one opens slowly.
- A cloud writer that crashes between an upload and its publication can leave an
  unused object in the bucket. Midge keeps what it cannot prove unused.

### Rollback

- The database and SST formats are unchanged. After a clean shutdown, 0.12.1
  opens the same storage, and 0.13.0 opens it again. The application must go back
  to the 0.12.1 API.
- Rolling back restores exposure to the bugs fixed here, above all cloud writes
  that stop after a slow upload (#1601) and in-memory databases that stop
  accepting writes (#1588). Keep a verified backup.

## [0.12.1]

### Added

- `WriteOptions::cloud_buffered()` acknowledges a cloud WAL append after the
  transaction becomes visible. Background sealing syncs and uploads the WAL.
  Callers choose this policy per transaction for replayable writes.
- `Transaction::batch_get` reads a group of keys from one transaction snapshot
  and reuses storage reads for keys that share SST pages (#1543).

### Fixed

- Local flushes verify the selected WAL outside the journal queue, index
  frozen versions to avoid repeatedly walking a hot key's history, and reuse
  verified sealed WAL coverage at publication (#1545).
- Cloud WAL seals can complete while a flush verifies its frozen rows (#1549).
- Whole-object cloud uploads use bounded SST partitions so a large memtable
  can flush within the upload budget (#1546).

### Rollback

- After a clean shutdown, keep the FORMAT 12 store and use the v0.12.0 binary.
  Rolling back restores exposure to the local flush stalls fixed by this patch.

## [0.12.0]

### Changed

- **Breaking:** Midge v0.12.0 creates and opens database FORMAT 12 with SST V12 only.
  Databases, caches and backups of earlier formats are refused with
  `CompatibilityError` and are not changed. Migration from 0.11.x is
  unsupported. Start 0.12.0 with a fresh database or cloud deployment. See the
  [FORMAT 12 compatibility guidance](docs/operations/migration-guide.md#0120-hard-break) (#1457).
- **Breaking:** Azure and S3-compatible table storage must have object
  versioning enabled before the first open.
- One atomically replaced root now names the exact manifest, intents, WAL and
  writer. Recovery restores that state or refuses to open.
- `cloud_async()` waits for the local WAL sync and a durable recovery boundary.
- A planned cloud writer handoff requires an empty private cache for the
  replacement. Ordinary same-cache recovery remains available to the writer.
- `background_write_bytes_per_second` applies to local flushes and to
  compaction. Cloud flushes are not paced.

### Removed

- **Breaking:** `Engine::upgrade_format_9`, the writable salvage recovery policy
  and `OpenOptionsBuilder::amortized_sync_floor`.
- **Breaking:** `OpenOptionsBuilder::block_cache_policy` and
  `OpenOptions::block_cache_policy_value` were removed. V12 readers manage their
  page caches within the read-memory budget.

### Fixed

- Replaced roots, manifests, intents and WAL history pages are removed from
  the live cloud inventory (#1514). Provider lifecycle rules reclaim
  noncurrent versions.
- Cloud reclamation runs on its own thread and makes progress with ordinary
  provider latency (#1515).
- Cloud retirement keeps its schedule during sustained writes and resumes
  generation-checked verification after a deadline (#1524).
- V12 keeps cache bookkeeping charged while its storage is retained and
  releases that storage when read pressure clears the page cache (#1522).
- `Engine::restore_provider_backup` verifies a provider-restored copy and
  publishes new object-version bindings in a separate cloud namespace (#1503).
- A failed WAL append reports `NoSpace` when the writer proves a durable
  rollback (#1528).
- An expired cloud handoff can return `Timeout` while the incumbent finishes
  the WAL seal it still owns (#1529).
- A cloud open that fails before runtime admission expires only its own
  grant and retains the private recovery evidence (#1531).
- Cloud flushes and compactions reuse verified pins for unchanged tables.
  New tables still require generation validation before publication (#1525).
- Cloud startup uses its reserved read window for generation-checked WAL
  ranges, reducing requests during larger checkpoint recoveries (#1532).
- An ordinary fresh cloud cache checks the incumbent lease before reading
  selected WAL. An expired lease still requires full replay verification and
  a conditional ownership change (#1533).

### Rollback

- Downgrading a FORMAT 12 database or cloud deployment to 0.11.x is
  unsupported. Keep existing 0.11.x deployments on their original storage
  with a compatible 0.11.x binary.

## [0.11.10] - 2026-12-27

### Changed

- Replace the unmaintained `chrono` dependency with `time` for lease records,
  backup timestamps, credential expiry and provider signing (#1439).
- In `cntryl-midge-durability`, `LeaseClock::now()` now returns
  `time::UtcDateTime`. Use `LeaseClock::now_millis()` for Unix milliseconds.

### Rollback

- Rollback to 0.11.9 is supported after clean shutdown. Both releases use the
  same database formats and UTC timestamp representation. Follow the
  [migration guide](docs/operations/migration-guide.md) after a crash.

## [0.11.9] - 2026-12-26

### Fixed

- Cloud flush and compaction retries now preserve the memory budget for SST
  name reservations. Shutdown drains recovered and requeued cloud WAL uploads
  before the final seal, including when reopening with an 8 MiB budget (#1409).
- Cloud compaction can reuse an SST name when admission fails before a worker
  or remote output takes ownership (#1412).
- A writer that loses its lease after publishing the cloud WAL catalog stops
  accepting writes and fails outstanding durability waits. Recovery can still
  use the published entry (#1414).
- SST trie readers reject overflowing 64-bit varints as corruption (#1429).
- `BloomWriter::new` now rejects invalid false-positive rates before allocation
  and builds a 64-bit filter for a rate of 1.0 (#1433).

### Rollback

- Rollback to 0.11.8 is supported. Both releases use the same database format.
  Follow the [migration guide](docs/operations/migration-guide.md) for cloud
  writer recovery and rollback.

## [0.11.8] - 2026-12-25

### Fixed

- SST scans and compaction now retain only a compact block-handle plan instead
  of every overlapping file's full sparse index. Cold scans can read at 32 MiB
  after restart, point readers keep their accelerators, borrowed indexes are
  not cached, and corruption is still rejected during budgeted open (#1405).

### Rollback

- Rollback to 0.11.7 is supported. Both versions use the same database format
  and durability rules.

## [0.11.7] - 2026-12-25

### Fixed

- Cloud flush and compaction metadata publication now use bounded raw capture,
  exact FORMAT 9/10 typed preflight, retained captured bodies and exact delta
  admission. Flushes can release their memtables at 32 MiB, startup compaction
  and cloud WAL retirement no longer apply obsolete 16x body admission, and
  full metadata checkpoints no longer allocate an uncharged second snapshot
  (#1402).

### Rollback

- Rollback to 0.11.6 is supported. Both versions use the same database format
  and durability rules.

## [0.11.6] - 2026-12-25

### Fixed

- A cloud flush that already committed locally now retries only its metadata
  mirror. Repeated capture refusals no longer rewrite the publication intent or
  grow the metadata body, and the retained flush recovers after metadata memory
  becomes available (#1399).

### Rollback

- Rollback to 0.11.5 is supported. Both versions use the same database format
  and durability rules.

## [0.11.5] - 2026-12-24

### Fixed

- A buffered local commit skips the 25 µs wait for more writes when the
  runtime queue is empty. The engine still collects queued transactions
  into a shared WAL append (#1396).

### Rollback

- Rollback to 0.11.4 is supported. Both versions use the same database format
  and durability rules.

## [0.11.4] - 2026-12-23

This release fixes the bugs that a review of the whole engine found. Check the
points under "Changed" before you upgrade.

### Added

- `MidgeError::Closed` says that an engine has stopped. An exhaustive `match` on
  `MidgeError` needs an arm for it (#1370).
- With the `otel` feature, `midge.cloud.upload` links to the commits whose
  records its WAL segment holds and reports their number in
  `midge.cloud.commits`. Links are limited to 128 per segment and 1024 retained
  per engine, and need the host bridge's OpenTelemetry context activation,
  which `tracing-opentelemetry` enables by default. Commit spans are not held
  open for them (#1278).

### Changed

- To preserve rollback for a previously salvaged cloud database, take a
  [backup](docs/user-guides/backup-and-restore.md) before the first 0.11.4
  writer opens it. Even a strict open can upgrade both WAL catalogs (#1393).
- Calls on a stopped engine return the new `MidgeError::Closed`. Code that
  matched another error after `shutdown` needs a change (#1370).
- `build()` rejects a `lease_ttl` under 250 milliseconds for local and in-memory
  databases, and a `storage_io_timeout` over `u64::MAX` milliseconds (#1369,
  #1377).
- After a crash, a container that restarts with the same process ID waits until
  the old lease has expired, by default 45 seconds. A clean shutdown still
  releases the lease at once (#1375).
- A strict open refuses a used local database whose `wal/` directory is missing
  (#1340).
- `wait_cloud_durable` for a `best_effort` commit now waits until a flush has
  published it. An assertion-only `cloud_strict` commit returns `Busy` while its
  family holds unflushed `best_effort` commits (#1353, #1354).
- A commit that times out before it is queued returns `Busy` instead of
  `Timeout`, and a cloud write that waits for a compaction to free disk space
  returns `WriteStall` instead of `NoSpace`. Both can be retried (#1337, #1382).
- GCS HMAC secrets are used exactly as Google issues them. A base64-encoded copy
  of the secret stops working (#1361).
- Numeric span attributes are exported as numbers, and `midge.cloud.bytes` counts
  all uploads. Dashboards and filters may need a change (#1286, #1384).

### Fixed

- Dropping a column family on a cloud database no longer blocks all flushes when
  the family still has a queued flush. Before, `drop_column_family` returned
  `OutcomeUnknown` and flushes of every family timed out until shutdown,
  although the store was healthy. While a drop waits, no new compaction starts
  (#1329).
- Flushes of several column families that wait for a file name no longer keep
  the engine busy. Before, two of them wrote and synced a manifest journal edit
  on every pass of the event loop until the running metadata publication ended.
  They now wait for it without any work (#1347).
- A file-name reservation that meets a running metadata publication no longer
  counts as a store failure. Before, the next flush without a reserved name
  could wait from one up to 10 seconds on a healthy store, most often the first
  flush of a new column family (#1358).
- An idle engine no longer uses a full CPU core when a cloud write-ahead log
  segment cannot be closed yet, because the log is fenced or because an older
  segment still waits for its upload retry. The segment is closed as soon as the
  older upload is accepted (#1350).
- When closing a cloud write-ahead log segment fails halfway, the engine now
  logs the error and waits for the retry delay. Before, it tried again at once
  and without a log line, and kept syncing the same segment (#1351).
- After a failed sync or a lost writer lease, the engine no longer tries the
  refused write-ahead log sync again and again. Waiting commits still get their
  error, and shutdown still reports the data that was not synced (#1352).
- A `cloud_strict` commit that only asserts values, and `wait_cloud_durable`, no
  longer fail with an internal error when the newest commit used `best_effort`.
  If the column family still holds `best_effort` commits that are not flushed,
  the assertion-only commit returns the retryable `Busy`: flush the family, then
  retry. A wait for a sequence that no commit has reached returns `false`
  (#1353).
- `wait_cloud_durable` no longer reports a `best_effort` commit as durable while
  it is only in memory. It returns `true` for such a commit after the flush that
  covers it is published. `cloud_durable_sequence` counts write-ahead log
  records only, and its documentation now says so (#1354). Repeated waits for
  an acknowledged logged write still succeed after many interleaved
  `best_effort` writes in other column families (#1391).
- Cloud shutdown waits for a flush to retry publishing its metadata when
  memory was temporarily busy. Previously it could report a stalled
  checkpoint before the retry was due (#1394).
- A failed background compaction no longer starts again at once. Before, a store
  outage could make the same compaction run and upload many times without a
  delay. Each failure now holds back only its own column family, for up to 1
  second at first and up to 30 seconds after repeated failures (#1346).
- A column family whose repair always fails no longer stops compaction of the
  others. Before, the repair was picked again on every turn (#1348).
- `compact_all` on a local database no longer reports success too early when a
  column family is dropped at the same time. The drop goes first, then the
  compaction continues (#1349).
- Compaction can no longer remove old versions that a transaction still reads
  when that transaction starts at the same moment (#1360).
- `midge.compaction.pending_bytes` and `estimated_pending_compaction_bytes` now
  show the real value. Before, they were always 0 unless a limit for pending
  compaction was configured (#1383).
- `midge.cloud.bytes` now counts all uploads: SSTs, metadata and the WAL catalog
  as well as WAL segments. Each attempt counts, also a failed one. The small
  leader lease and metadata pointer records are not counted (#1384).
- A commit that needs a check (`insert`, `AbortOnWriteConflict` or
  `assert_value`) can use all the memory its transaction was admitted for.
  Before, such a commit was refused with `ResourceLimit` above 8 MiB once its
  column family had an SST file, although the same commit without a check worked
  (#1330).
- A commit gives its transaction memory back before its caller gets the answer.
  Before, a caller that committed large transactions one after another could
  have the next one refused with `ResourceLimit` (#1330).
- A commit above 16 MiB waits its turn while an earlier commit or the closing of
  a write-ahead log segment is under way. Before, it was refused with
  `WriteStall`, although its transaction had already paid for the memory (#1372).
- A spilled commit now finishes while other writes go on. Before, every write in
  any column family made its check start again, so under steady writes it could
  run until it timed out. Now only a write to the families it checks does that,
  and a commit with nothing to check does not wait for a check at all. After
  three restarts, new writes to those families wait until the commit is done.
  This also applies to large commits that stay in memory (#1331).
- A commit whose check had to start again is no longer refused because of its
  own memory. Before, a commit that used more than half of the check budget
  returned `ResourceLimit` after a restart (#1336).
- A transaction larger than 64 MiB commits however much memory transactions may
  use. Before, one that fit into the transaction memory pool was refused at
  commit, while a smaller pool let it through. It now moves to spill files when
  it outgrows one write-ahead log record. An entry too large for a record of its
  own is refused with `ResourceLimit` before anything is written; before, it
  stopped the writer until the database was reopened (#1363). Cloud commits
  accept entries that fit a record after compression, just as local commits
  do, subject to the cloud replay and storage budgets (#1392).
- A commit that times out before anything is queued for the write-ahead log, for
  example while a lease renewal holds the writer lock, returns `Busy` and can be
  retried. Before, it returned `Timeout` and every later write failed until the
  database was reopened. A timeout after that point still stops the writer
  (#1337).
- One refused write no longer slows down every later commit in an in-memory
  database. Before, each commit then searched the whole memtable for old
  versions, even when there were none (#1359).
- A storage verification or a backup that timed out no longer blocks later
  writes. Before, its request could still run after the caller had given up, and
  then every write, flush and shutdown was refused or timed out until the
  database was reopened (#1333).
- Deleting an old cloud file no longer stops reads and commits while the store
  answers slowly. Before, the engine waited for the whole check and deletion of
  the file each time it had to save its metadata. The file is now checked in the
  background, and saving metadata goes first (#1334).
- Large cloud files that are no longer needed are now deleted also when reading
  them back for the check takes longer than the storage timeout. Before, the
  check started from the beginning each time and never finished, so the file
  stayed in the store. The timeout now applies to each request, and the check
  continues where it stopped (#1335).
- `shutdown` now returns an error on every call after an internal panic of the
  engine. Before, it could report success although the last commits had not
  reached the cloud (#1345).
- A database opens again after a column family was dropped whose file move had
  failed before, for example on a full disk. Before, the leftover record of the
  move made every later open fail with `Corruption`, also with
  `RecoveryPolicy::Salvage`. A database that is already in this state opens
  without repair, and nothing of the dropped family comes back (#1332).
- An engine that lost its lease can no longer write database metadata. Before,
  an engine that stalled between its lease check and the write could add a
  record to a manifest journal that its successor already used, and the database
  could then not be opened again. All metadata writes on disk now hold the lease
  lock (#1374).
- A power loss while the engine appends to the intent log no longer blocks a
  strict open. The disk can lose one page in the middle of that last, never
  acknowledged append. Before, this was reported as corruption. Any other damage
  still is (#1338).
- A salvage open repairs a damaged intent log. Before, the engine opened, but
  every flush failed and a strict open stayed impossible. The damaged log is
  kept as `intent_log.json.corrupt.<millis>` (#1339).
- A power loss during the first metadata write after a checkpoint no longer
  blocks a strict open, if the checkpoint holds every acknowledged change
  (#1355).
- The engine warns before the metadata of a cloud database gets too large to
  publish. The documentation promised 64 MiB, but the real limit depends on the
  memory budget and is at most 8 MiB under FORMAT 10 and 16 MiB under FORMAT 9.
  The performance tuning guide now lists the limits (#1356).
- Startup preserves unrelated temporary files and files in `cloud_recovery`,
  `txn`, and `sst-cache` across reopens. The remote block cache stays disabled
  when its directory contains unrelated files (#1357, #1390).
- A salvage that was interrupted can be repeated. Before, a crash after salvage
  shortened a damaged write-ahead log segment and before it recorded that could
  make every later salvage fail, and a strict open could accept the shortened
  segment without its lost rows (#1341).
- Salvage keeps the undamaged start of a sealed write-ahead log segment that is
  shorter than it should be. Before, it set the whole segment aside, so a
  repeated salvage could keep fewer rows than the first one (#1342).
- Salvage of a cloud database copies a damaged write-ahead log segment before it
  records where to cut it. Before, if the copy could not be made, the next open
  cut the segment anyway and the damaged part was lost (#1343).
- Cleanup of old write-ahead log segments in the store keeps the segments that
  salvage set aside. Before, a later writer could delete them. The publication
  catalog of a salvaged database has a new field, `set_aside`, and older
  versions refuse to open such a catalog (#1344).
- A strict open refuses a local database that was used before but whose
  write-ahead log is missing, and `midge verify` reports it. Before, the
  database opened as healthy without the rows that were only in the log. To go
  on without the log, open the database once with `RecoveryPolicy::Salvage`
  (#1340).
- A value of several MiB that was committed and flushed can be read again.
  Before, reading it could fail with `ResourceLimit` for good, because its
  stored and its decoded form together did not fit the read pool. A read now
  drops cached blocks and then uses idle engine memory, within the memory budget
  (#1380).
- Large values stay readable when the block cache is full. Before, cached blocks
  took the memory that the read needed, and were not dropped for it (#1381).
- Compaction of many small entries no longer writes files that cannot be read.
  Before, the filter of such a file could exceed the memory for file metadata,
  and every read of its keys failed with `ResourceLimit`. Compaction now starts
  a new file earlier. Existing files with a large filter can be read too, with
  more block reads for each lookup (#1378).
- Many range deletes in one flush no longer make the other keys of that file
  unreadable, and such files can be compacted. A memtable with many range
  deletes is now flushed earlier (#1379).
- A read no longer waits forever when other work fills a shared memory budget
  while an SST has to be opened. It continues, or fails with `ResourceLimit`
  (#1364).
- Concurrent reads of many SSTs no longer fail with `ResourceLimit` while unused
  open files could be closed to make room (#1365).
- A damaged SST block that claims a huge size is reported as `Corruption`.
  Before, the read could fail with `ResourceLimit`, which looks like a passing
  problem (#1366).
- The API guide states the entry size limit of the current SST format. For a
  three-byte key the largest value is 67,108,830 bytes (#1368).
- `OpenOptions::block_size()` and the documentation of `Goal` state the block
  size that is really written, 64 KiB for every goal. Before, they promised 16
  to 128 KiB. The files do not change (#1371).
- A large transaction no longer stops all cloud uploads. Before, a write-ahead
  log segment that needed more upload memory than `wal_upload_memory_bytes`
  allows was never uploaded, no later segment was published, and strict commits
  reported an unknown outcome. Such a segment is now sent in parts, or alone
  when the store takes only whole objects. A database that was stuck this way
  catches up when it is reopened (#1372).
- A strict cloud commit no longer reports an unknown outcome because earlier
  uploads still use the upload memory. It waits for them, up to its own deadline
  (#1373).
- A cloud write that only has to wait for a running compaction to free local
  disk space gets the retryable `WriteStall` instead of `NoSpace`, and
  `wait_for_write_stall_clear` waits for that compaction (#1382).
- A second container can no longer take over a local database that is in use.
  Before, two containers with the same process ID and hostname had the same
  holder ID, and the second one took the lease of the first at once. The holder
  ID now has a random part. After a crash, a container that restarts with the
  same process ID now has to wait until the lease expires, by default 45
  seconds. A clean shutdown still frees the database at once (#1375).
- A writer on a local database keeps running when its lease renewal meets
  another lease operation, for example the late cleanup of an older writer.
  Before, that stopped all writes until the database was reopened. The renewal
  is now tried again while the lease is valid (#1376).
- An open without a time limit that fails after it took the lease now releases
  it, so a retry works at once. Before, the retry had to wait until the lease
  expired (#1367).
- `build()` rejects a `lease_ttl` under 250 milliseconds for local and in-memory
  databases. Before, it accepted values that expired before the first renewal,
  and every write failed (#1369).
- `build()` rejects a `storage_io_timeout` over `u64::MAX` milliseconds. Before,
  the open failed later with a misleading lease error (#1377).
- Calls on a stopped engine return `MidgeError::Closed`, which does not advise a
  retry. Before, they returned `Busy`, so a thread that polled metrics could
  retry forever. While a shutdown is still running, calls return `Busy` as
  before (#1370).
- Numeric span attributes, for example `midge.batch.bytes`, are exported as
  numbers. Before, they were strings, so a trace backend could not sum or
  compare them. A host that filters on the string form has to change its filter
  (#1286).
- Errors, logs and `Debug` output no longer contain the query of a request URL.
  Before, a failed connection to Azure put the SAS token into the error text and
  the log. Requests for tokens and credentials name only the server.
- Requests with a GCS HMAC key are signed correctly. Before, Midge decoded the
  secret first, so a secret as Google issues it gave a wrong signature (#1361).
- A short outage of the token endpoint no longer fails cloud requests and lease
  renewals while the current token is still valid. Midge now refreshes tokens in
  the background during their last five minutes and tries again after 30 seconds
  if that fails. This covers Azure, GCS and the default AWS credentials (#1362).
- A large upload is retried when S3 reports a temporary error with status 200.
  Before, the whole flush or compaction attempt was lost (#1385).
- Cleaning up old write-ahead log segments in the store no longer blocks a
  finished flush or compaction. Before, a cleanup that kept failing was started
  again at once, so a `compact_all` could time out and other compactions could
  not publish. Finished work now goes first, and a failed cleanup waits one
  second before its next try, then longer each time, up to 30 seconds (#1328).
- Compaction no longer takes a flushed file whose flush has not finished, for
  example because the store did not answer. Before, `flush_cf`, `compact_all`
  and shutdown could then fail until the database was reopened, and after a
  crash recovery could add the old file back, which could make deleted keys
  visible again. `compact_all` leaves out such a file; older files are
  compacted as usual (#1326).
- A column family can be used normally when the store's reply to its creation
  was lost. Before, the local journal did not record the family: flushing it
  and shutting down failed, and after a crash the database could refuse to open
  from its local directory with `flush frontier is missing for family`. The same
  happened when the local journal write failed after the store had accepted the
  creation (#1318).
- Errors during a cloud outage no longer name the wrong problem. A failed
  manifest upload whose object is missing now reports the store's failure
  instead of `Corruption`, and the text of a `Fenced` error no longer always
  says that the writer epoch is stale (#1315).
- A `compact_all` that times out just before its result is published now deletes
  the files it had written, on disk (#1322) and in the store (#1324). Before,
  they stayed until the database was reopened. A file that the store fails to
  delete still does.
- A queued flush that cannot reserve its file name during a cloud outage no
  longer uploads a full copy of the metadata every second. The wait between
  tries now doubles from 1 second to 10 seconds, and is shared by all column
  families. `flush_cf`, `drop_column_family` and shutdown still try without
  that wait. After an outage, a background flush can start up to 10 seconds
  later than before (#1314).
- A failed cloud write or a `compact_all` timeout during a compaction no longer
  stops all compaction until reopen. Before, L0 files built up after such a
  failure and writes ended in a permanent `WriteStall`. The interrupted
  compaction now stays pending and is tried again after 1 second, then up to
  every 10 seconds. No other compaction is published until it has finished. A
  `compact_all` that times out still returns `Timeout`, and a compaction that
  had started publishing finishes in the background. One that had written
  nothing yet no longer blocks later compactions either (#1310).
- A failed or timed-out registry write during `create_column_family` or
  `drop_column_family` no longer stops all writes until reopen. If the store
  had not applied the write, nothing submitted it again, so writes stayed
  `Fenced` and shutdown timed out even after the store recovered. The engine now
  submits the same operation again after 1 second, then up to every 30 seconds,
  on the next column-family call, and at shutdown. The interrupted change then
  takes effect. New writes are still refused while its result is unknown, but
  uploads of writes accepted earlier now finish, where one that completed in
  that time stopped the WAL for good (#1313).
- A `create_column_family` or `drop_column_family` that fails just before its
  registry write is sent no longer makes every later column-family call return
  `Fenced` until reopen. The next call discards the failed change, which never
  reached the store (#1313).
- A lease read that times out during a commit no longer stops every later
  durable write until reopen. The check runs before anything is logged, so the
  commit now returns `Busy`, as it already did when the same read failed with a
  server or connection error. It returned `Timeout`, which the engine treats as
  a write that may be in the WAL (#1316).
- Failed cloud metadata publications no longer block a FORMAT 10 database. Two
  failed uploads, at any time apart, used up the fixed upload slots for good:
  every later flush, compaction and column-family change failed with
  `all FORMAT 10 cloud admission slots are occupied`, also after reopening.
  Three failed upgrades from FORMAT 9 blocked the upgrade in the same way. Both
  now release the slots of publications that can no longer complete, and a
  database that is already blocked recovers. FORMAT 9, the default, was not
  affected (#1306).
- An idle engine no longer publishes a full copy of its metadata every second
  while the cloud store refuses it. The wait between two attempts to reserve
  SST file names now doubles from 1 second up to 30. Flushes and compactions
  reserve their own names and are not delayed (#1307).
- A `wait_cloud_durable` timeout that expires while the WAL segment is being
  sealed no longer stops the writer. The seal runs under
  `runtime_response_timeout`, whatever the caller's timeout, so the wait returns
  `Ok(false)`, the segment still uploads, and later commits succeed. A writer
  handoff that runs out of time during its seal no longer stops the incumbent
  either (#1280).
- Starting a child process while Midge releases a filesystem lock no longer
  keeps that lock held. A lease renewal that met such a lock counted as a lost
  lease and stopped the writer (#1297).
- A read that fails while a streamed SST upload is being verified is reported as
  `Internal`. It was reported as `Corruption`, although nothing showed that the
  stored bytes were wrong. An object that is gone, replaced or different is still
  reported as `Corruption` (#1291).
- `wait_cloud_durable` calls that have timed out no longer hold places in the
  WAL queue, where enough of them made commits fail with `WriteStall` (#1289).
- An object store outage no longer leaves metadata publication blocked until
  reopen. Failed publications could use up all capture slots or their memory,
  and nothing released them once the store worked again (#1303).
- A timed-out metadata publication no longer keeps retired files in the object
  store while the engine is idle. Idle maintenance finishes it (#1292).
- A failed deletion of a retired SST is always retried. A retry that ran while
  the failure was being recorded could forget the file, which then stayed in the
  object store until reopen (#1301).
- Linking a flush to a commit no longer re-enters the commit's span, which
  moved the exported end of `midge.commit` to the start of the flush.

### Rollback

- Rollback to 0.11.3 is supported for local databases and cloud databases whose
  WAL catalogs lack the new `set_aside` field. Version 0.11.3 rejects that
  field even when the list is empty.
- For a cloud database salvaged by an older version, back up **before the
  first 0.11.4 writer opens it**. A normal open can add `set_aside`. For a
  database that has never been salvaged, back up before running salvage in
  0.11.4. Once the field is present, restore the earlier backup with 0.11.3.
  Writes made after the backup will be absent (#1393).

## [0.11.3] - 2026-12-17

### Changed

- Automatic compaction retries back off under reservation pressure and log
  bounded live reservation owners. Requests that exceed idle upload capacity
  are reported once per pressure episode.

### Fixed

- Automatic compaction no longer immediately retries the same inputs after
  upload admission fails. It resumes when the retry deadline expires and
  reservation pressure clears (#1265, #1266).

### Rollback

- Rollback is supported. This release makes no on-disk format changes.

## [0.11.2] - 2026-12-13

### Changed

- SST scans reuse decoder state and buffers across restart intervals and
  blocks to reduce allocations (#1263).
- Centralized dependency versions in the workspace manifest and refreshed
  the locked dependencies.

### Fixed

- SST scans now report corruption when restart offsets repeat or run
  backwards. Previously, these offsets could cause a panic (#1263).

## [0.11.1] - 2026-12-13

### Added

- Count or fold the visible rows of a transaction scan without materializing
  them: `Transaction::count_scan` and `Transaction::try_fold_scan`, also on the
  mockable transaction trait (#1253).

### Changed

- Transaction scans that have no writes of their own skip the merge with the
  write set (#1252).
- Scans read their first SST block into the block cache and ramp readahead
  from 16 KiB to 256 KiB. The first row of a scan over SSTs arrives 2.5–13×
  sooner (#1255).
- Point gets in a transaction cost about 38% less (#1258):
  - releasing a snapshot no longer locks every shard of the pin registry;
  - the snapshot pin guard no longer clones the runtime handle;
  - the transaction write set allocates no spill reader cache until it spills;
  - the final transaction release skips the shutdown condvar when nothing is
    waiting.
- Budgeted scans reserve each restart interval's key arena once instead of in
  doubling steps (#1261).

### Fixed

- Reopen after a power loss that kept the first page and new length of an
  unsynced manifest journal append but lost a later page. Replay now treats
  that record as a torn tail instead of corruption (#1256).

## [0.10.0] - 2026-12-08

### Added

- Configure a cloud WAL recovery memory allowance independently of runtime
  memory and inspect both phases through `EngineMetrics`. With an explicit
  allowance, the startup writer checkpoints the replayed tail before runtime
  admission (#1238).

### Fixed

- Reserve cloud flush staging before dispatch and keep flush callers queued
  while acknowledged data waits for reusable staging (#1233).

## [0.9.0] - 2026-12-07

### Added

- Set a memory ceiling across multiple engines in one process with
  `SharedMemoryBudget`. Runtime metrics report current and peak memory
  reservations and bytes retained by retired memtables (#1224).
- Set a CPU allowance with `OpenOptionsBuilder::cpu_budget_millicores`.
  Midge sizes its workers from the effective CPU allowance and shares
  compaction execution capacity across jobs (#1228).

### Changed

- Apply memory admission to pending writes, memtables, WAL, scans, flush,
  and compaction. Persistent transaction spills batch staging writes and
  count toward the engine memory and local storage budgets (#1224, #1225).
- Stream WAL replay through bounded scratch storage so a smaller replacement
  writer can recover larger committed transactions from the previous
  deployment (#1226).
- Wake runtime maintenance and CloudAsync commit processing on I/O completion
  (#1227).
- Refresh compatible Rust dependencies, including Serde JSON and Hyper, and
  share one OpenTelemetry requirement across the engine and core crates.
- Run provider contracts, Sqrzl discovery, and native recovery in parallel.
  CI runs the workspace suite on both Linux architectures, and Package
  Qualification exercises the opt-in telemetry and CLI allocator.

### Compatibility and rollback

- `RuntimeMetricsSnapshot` adds the public `retired_memtable_bytes` and
  `memory_budget` fields. Update struct literals and exhaustive patterns.
- The durable database and cloud formats are unchanged. Rollback to 0.8.0 is
  supported with constraints. Complete recovery with 0.9.0 and stop that
  writer cleanly before restarting the 0.8.0 application. See the
  [migration guide](docs/operations/migration-guide.md#080-to-090).
- The resource limits can surface backpressure earlier with tight budgets or
  long-lived scans. Verify headroom under the application's peak load. The
  [performance tuning guide](docs/operations/performance-tuning.md) describes
  how to observe reservations and adjust budgets (#1229).

## [0.8.0] - 2026-12-03

### Added

- `EngineApi`, `TransactionApi`, `EngineAdministration` and `TransactionConditions` traits, implemented by `Engine` and `Transaction`, so consumers can substitute a test double. `ErasedEngine` adapts any implementation to the object-safe `DynEngine` for runtime selection, and `ScanIterator::from_iter` lets alternative transactions return scans. Existing code is unaffected.
- `PreparedReplacement::cancel(timeout)` confirms that an abandoned handoff attempt is terminal, so the next higher-generation candidate can prepare immediately instead of waiting for the attempt to expire (#1187).

### Changed

- The opt-in `otel` feature emits OpenTelemetry spans and metrics. The
  `telemetry` and `telemetry-otlp` aliases still enable instrumentation.
  Applications configure their own subscriber, providers, and exporters
  (#1200). See the [OpenTelemetry guide](docs/operations/opentelemetry.md).
- Wake the runtime when a local WAL receipt completes to reduce acknowledgment
  latency (#1197).

### Fixed

- Recover page-granular torn appends at the end of the active manifest
  journal and WAL segment (#1191, #1192).
- Recover atomically published filesystem lease locks after a crash (#1188).
- Keep admitted column-family drops replayable after the caller loses the
  response (#1193).
- Judge writer handoff attempt expiry using the lease clock (#1195).
- Use portable SST paths for filesystem readers (#1185).

### Compatibility and rollback

- Rollback to 0.7.0 is supported with constraints. Stop the 0.8.0 writer
  cleanly after recovery and restore the prior application's telemetry
  configuration. See the [migration guide](docs/operations/migration-guide.md#070-to-080).

## [0.7.0] - 2026-11-28

### Added

- Opt in to a directed writer handoff with deployment generations, reversible drain, and strict recovery on shared disk or cloud storage. A replacement can prepare while the incumbent serves traffic.

### Fixed

- Reconcile a completed cloud WAL publication after an overlapping segment seal so the writer can advance its durable frontier (#1153).

### Compatibility and rollback

- The first upgrade from a legacy writer requires a clean stop and reopen. Handoff-capable deployments can roll back to an earlier capable binary by using a higher deployment generation. To return to a legacy writer, stop the current writer cleanly first.

## [0.6.2] - 2026-11-27

### Fixed

- Automatically flush a local memtable when aggregate pressure stalls writes
  across column families, even when each family is below its own flush
  threshold (#1141, #1144).

### Changed

- Iterate candidate SST blocks without allocating a temporary list (#1139).
- Move the engine and CLI crate to `crates/midge`. Local Cargo path
  dependencies must use the new crate path (#1140).

### Documentation

- Document S3 backup and point-in-time recovery procedures (#1138).

### Compatibility and rollback

- Rollback to 0.6.1 is supported. FORMAT 9 remains the default, FORMAT 10
  remains opt-in, and the SST and WAL formats are unchanged.

## [0.6.1] - 2026-11-27

### Changed

- Split engine internals into four workspace crates for core utilities,
  storage, durability, and tables. Applications still depend on
  `cntryl-midge` and use the same public API and Cargo features (#1107).
- Reduce temporary allocation and repeated processing in compaction, SST
  construction, and WAL encoding and replay (#1111, #1113, #1119, #1121,
  #1123, #1125, #1129, #1131, #1133, #1136).

### Fixed

- Exclude in-progress CloudSim WAL catalog staging files from backups
  so a concurrent catalog update cannot invalidate the backup (#1108).

### Compatibility and rollback

- Rollback to 0.6.0 is supported. FORMAT 9 remains the default, FORMAT 10
  remains opt-in, and the SST and WAL formats are unchanged from 0.6.0.
  Databases written by 0.6.1 need no conversion to reopen with 0.6.0.

## [0.6.0] - 2026-11-22

### Added

- `Engine::upgrade_format_9(&options, timeout)` explicitly upgrades a
  strictly valid FORMAT 9 database to the crash-safe FORMAT 10 metadata
  authority. Existing databases are not upgraded automatically, and new
  databases continue to use FORMAT 9.
- Export a snapshot of WAL sync phase metrics for commit-path observability
  (#1101).

### Fixed

- Harden cloud metadata publication, writer-lease transitions, and WAL
  recovery under retries, timeouts, failover, and concurrent cleanup
  (#1068–#1104).

### Compatibility and rollback

- FORMAT 9 remains the default and is still supported. FORMAT 10 is selected
  only by the explicit upgrade API; SST V5 and the cloud WAL catalog format
  remain unchanged.
- After a database is upgraded to FORMAT 10, v0.5.3 cannot open it. Rollback
  requires restoring a verified pre-upgrade backup or an application export.

## [0.5.3] - Unreleased

### Added

- `OpenOptionsBuilder::compaction_levels(CompactionLevelConfig)` sets the L1
  target size, level multiplier, level count and grandparent overlap limit.
  Defaults are unchanged. A store that already holds SSTs deeper than the
  configured `max_levels` refuses to open and changes nothing (#925).
- `OpenOptionsBuilder::amortized_sync_floor(AmortizedSyncFloor)`, off by
  default, for local storage. It records the WAL ledger floor every 256 KiB or
  20 ms instead of after every strict sync. On a 16-writer strict workload this
  measured 1.58K against 1.20K transactions per second. With it on, damage
  inside that window is truncated on recovery where the default refuses a
  strict open; honest power loss or a crash still loses nothing. See
  `docs/user-guides/transaction-durability-contract.md` (#904).

### Changed

- Background compaction picks the overfull inner level with the highest debt
  ratio instead of the deepest one, and advances through each level's key range
  with a cursor instead of always starting from the lowest keys (#925).

### Fixed

- Creating a column family while a strict commit group is in flight returns a
  retryable `WriteStall` instead of an `Internal` error (#1045).
- The internal grandparent-overlap roll counter read zero after compaction
  slots were configured (#948).

### Removed

- The `cloud_integration` Cargo feature. It only enabled `cloud-all`, which is
  the default.

### Compatibility and rollback

- Persisted formats are unchanged from 0.5.2, and both versions read each
  other's data. A store written with `amortized_sync_floor` on opens under
  0.5.2 and under the default floor.
- Rolling back to 0.5.2 needs no data conversion. A store that used
  `compaction_levels` with a non-default layout stays readable; 0.5.2 compacts
  it toward the built-in level sizes.

## [0.5.2] - Unreleased

### Changed

- SST point lookups stop at the first version visible to the snapshot instead
  of decoding every version of the key. Reading the latest of 8,192 versions
  went from about 220 µs to about 0.4 µs (#1030).
- SST readers keep the block index as the decoded block plus fixed-width
  offsets, borrowing keys instead of copying each one, and charge their memory
  pool exactly what they retain instead of an estimate. A 10M-key reader
  retains 12 MB instead of 48 MB. A 4 GiB pool admits 374 readers of a 4 GiB
  SST, up from 129 (#1031).
- Data-block blooms target 0.1% false positives instead of 1%. A cold cloud
  miss pass over a 100K-key SST fetches 0.49 MB in 8 ranges instead of 2.07 MB
  in 43. Blooms are about 1.5× larger. The writer charges the bloom bytes it
  retains, and a 10M-key flush peaks at 37 MB of construction budget instead
  of 161 MB (#1032).

### Compatibility and rollback

- This candidate keeps the 0.5.0 and 0.5.1 persisted formats and public API.
  The bloom header records its own size and probe count, so 0.5.1 reads SSTs
  written by 0.5.2 and 0.5.2 reads SSTs written by 0.5.1.
- Rolling back to 0.5.1 restores the old read costs and memory charges. It needs
  no data conversion.

## [0.5.1] - Unreleased

### Fixed

- Release discarded column-family memtable pressure and wake writers waiting
  on other families (#1022).
- Keep the live family catalog aligned with committed column-family changes
  after a caller timeout, and report an unknown outcome when an admitted DDL
  response is lost (#1024).
- Exclude SSTs retained for snapshots of dropped families from write-admission
  compaction debt while retaining the data for those snapshots (#1025).
- Fence writes and metadata changes after an uncertain local column-family
  journal append, preventing later acknowledged writes from being lost if
  recovery replays the change (#1026).

### Compatibility and rollback

- This candidate retains the 0.5.0 persisted formats and public API. A
  submitted create or drop can now return the existing `OutcomeUnknown` error;
  reconcile its result before retrying. An uncertain local DDL journal write
  requires reopening the engine.
- Rollback to 0.5.0 reintroduces the defects above. Qualify upgrade and recovery
  on the final candidate and preserve a verified backup before changing binaries.

## [0.5.0] - 2026-10-29

### Added

- Cloud-durable sequence observation and `Engine::wait_cloud_durable`,
  per-operation latency histograms, WAL sync phase timings, and nonblocking
  durability-frontier sampling. Cloud-durable historical reads remain deferred.
- Optional `alloc-mimalloc` for binaries and benchmarks; the library installs
  no process allocator. Release and benchmark profiles use thin LTO.
- Loom models of the lock-free skiplist's insert, append and read races under
  `cfg(midge_loom)`, and a documented miri run of its unit tests, both part of
  the local gate for memtable changes (#931).
- A differential fuzz target and proptest, `engine_differential`, that replay
  random multi-key histories with snapshots, TTL, range deletes, flushes,
  compactions, reopens and power-loss crashes against a `BTreeMap` model, plus
  a concurrent-writer mode reconciled by commit sequence (#951).

### Changed

- **Breaking persisted format: database FORMAT 9 and SST V5.** Manifest and
  intent persistence use bounded binary frames with CRC32C. SST V5 uses compact
  entry headers, independent restart keys every 16 entries, and checked restart
  continuation metadata. Older database and SST formats are rejected without
  mutation; this release has no in-place upgrade from 0.4.x.
- Cloud metadata layout v2 publishes immutable manifest snapshots/edits through
  a separately fenced committed pointer. Lease v4 and initialization sentinel
  v3 replace the prior lease-embedded pointer. WAL publication catalog v3,
  segment v2 and exact acknowledged recovery floors remain unchanged.
- Commit/WAL and background maintenance pipelines preserve ordered whole-unit
  visibility while moving admitted work off the event loop. Cloud cleanup
  retains snapshot, compaction, intent and in-flight publication dependencies.
- Point reads stop at a deciding source after preserving L0 sequence order;
  SST handles remain open, reader caches are sharded, and range-tombstone
  coverage is indexed. Memtable and SST scans stream with bounded buffers.
- SST publication streams large immutable files through provider multipart or
  resumable protocols. Checksums must match exact source bytes and pinned
  identities; missing receipts retain identity-pinned readback.
- Cloud mode caches fetched remote SST ranges on local disk, keyed by the
  object's pinned identity and checksummed, in a quarter of a local storage
  budget of at least 32 MiB. That quarter is carved out before WAL, spill,
  flush and staging admission, which now see three quarters of
  `local_storage_budget`. A reader open fetches the object's last 64 KiB once
  instead of one request per metadata block, so `remote_range_bytes_total`
  counts the prefetched tail (#938).
- Range scans no longer insert the SST blocks they read into the block cache
  unless they are bounded by a `limit` of at most
  `Query::SMALL_SCAN_FILL_LIMIT` rows, so a one-pass scan leaves the
  point-read working set cached; `Query::cache_fill(CacheFill::Normal)` or
  `CacheFill::Bypass` overrides the choice (#944). `Query` gains the public
  `cache_fill` field.

### Fixed

- Reject WAL records that carry a `COMPRESSION` tag without a `VALUE` field.
- Report an admitted write whose commit outcome cannot be established as
  `OutcomeUnknown`, so callers do not mistake a timeout for proof of no write.
- Keep SST cache identities structural and validate restart continuation links
  during point lookup, including user-key histories spanning restart intervals.
- Preserve progress under local/cloud compaction pressure and reconcile lost
  conditional cloud mutation responses without blindly replaying effects.

### Compatibility and rollback

- Rust MSRV is 1.97. Database FORMAT 9/SST V5 and cloud metadata layout v2 are
  required. See [the migration guide](docs/operations/migration-guide.md) for
  the 0.4.x-to-0.5.0 application-level export/import procedure.
- **Binary rollback against a 0.5.0 store is unsupported.** Restore the
  preserved 0.4.x database/prefix and matching binary; reconcile writes made
  after cutover separately. Never rewrite a FORMAT marker to force an open.
- Exact WAL recovery floors and raw TTL retention are preserved. Destructive
  TTL reclamation and weaker WAL detection floors are not enabled. The SST
  redesign belongs to 0.6.0, whose in-place upgrade is a future requirement,
  not a capability delivered here.
- Qualification and measured performance are recorded per source and topology.
  Sqrzl evidence is not a live-cloud or RocksDB/Pebble parity claim. Performance
  baselines, hybrid latency/lag/cost evidence and cold-start measurements are
  deferred to 0.6.0; existing noisy or incomplete rows remain inconclusive.
  Release publication requires the final candidate to pass the release checklist.

## [0.4.1] - 2026-10-16

### Fixed

- Bound cloud WAL catalog decode, publication, retirement and startup salvage
  allocations using the retained containers and provider payload ownership
  rather than a multiple of the encoded catalog size (#886–#888). Native S3,
  Azure and GCS regressions cover incident-sized catalogs within Fitz's
  unchanged maintenance pool. Temporary decode admission refusal preserves
  receipt-confirmed cached authority; ambiguous writes still invalidate it.
  Retirement also admits the copied rows and nested family frontiers kept
  through conditional publication before releasing their original catalog.
  Persisted formats, epoch fencing and conditional retirement are unchanged.

### Compatibility and rollback

- No supported public API or persisted-format change from 0.4.0. Database
  FORMAT 8, SST V4, cloud catalog v3 and lease metadata v3 remain required.
  Older stores still require logical export/import into a fresh prefix.
- Rollback to 0.4.0 is supported after clean shutdown and preservation of the
  original store, subject to its catalog memory limits. It reintroduces the
  catalog admission failures fixed here and is unsuitable for affected stores.

## [0.4.0] - 2026-10-14

### Changed

- **Breaking on-disk format: database FORMAT 8 (#843–#866).** FORMAT 8
  requires SST V4 and durable per-family flush frontiers. WAL segments are
  linked and named in `wal/LEDGER`; the ledger records segment facts and
  durable sequence reservations. Manifest journal records require their edit
  envelope, key bounds use the canonical hex encoding, and legacy WAL
  checkpoint fields are removed. Current binaries reject database formats
  1 through 7 with `CompatibilityError`; there is no in-place upgrade.
- **Breaking cloud metadata formats (#844, #866).** Cloud WAL publication
  catalog v3 is a chained history whose sealed-segment summaries include
  record counts and per-family maximum sequences. Retirement is authorized by
  a committed shared manifest generation. Cloud lease metadata advances to
  version 3. These formats have no migration path; move cloud databases by
  logical export and import into a new prefix.
- **Breaking Rust integration API (#868).** Public storage integration
  capabilities changed: custom `CloudBackend`, `LeaderStore`, and filesystem
  implementations must adopt the focused capability interfaces and scoped
  acquisition/lock contracts. The public metrics fields used for WAL
  checkpoints were also replaced by the per-family flush-frontier view (#844,
  #866), and `MidgeError::OutcomeUnknown` distinguishes commits whose outcome
  cannot be confirmed (#866).
- **Breaking backup contents (#844).** A backup captures `wal/LEDGER` and the
  segments the ledger names, read inside the capture barrier, instead of
  everything under `wal/`. Orphaned segment files, `wal/salvaged-*/`
  directories and `.salvage-retained` copies are no longer captured, and a
  ledger that cannot be read fails the backup.
- **WAL writer fencing (#872).** Related same-epoch append, sync, and ledger
  effects share counted fencing ownership, reducing repeated lock admission
  and authority reads while preserving lease-transition exclusion.
- Empty range deletes are rejected with `InvalidArgument` (#866).

### Fixed

- Honor metrics-only telemetry configuration so benchmark and qualification
  callers can install their own tracing subscribers (#882).
- Preserve coherent, version-pinned control reads when a concurrent writer
  replaces the object afterward, avoiding spurious corruption during cold-cache
  takeover. Stale compare-and-swap attempts remain rejected (#880).
- Recovery seals and syncs the WAL tail it replayed before serving any read,
  so a power loss after a process crash no longer loses values recovery
  already returned (#843).
- A sequence number returned for a commit whose unsynced WAL record a power
  loss dropped is never handed out again (#843).
- Replay follows the WAL ledger's linked chain, so segments an older writer
  epoch wrote are no longer skipped as stale behind a regressed segment id
  (#843).
- A transaction that spans column families is refused before any sequence
  is allocated (#843).
- A predecessor that reopens its old cache after a successor took over no
  longer replays its unpublished WAL tail over the successor's
  `cloud_strict()` commits, even after the successor's catalog entries
  retire (#844).
- A crash during cloud salvage no longer lets the next open replay cataloged
  segments past the hole: one catalog compare-and-swap sets the suffix aside
  and raises the sequence floor before the WAL ledger changes (#844).
- Point and bounded-prefix reads remain correct when duplicate SST successor
  boundaries span many retained versions; unverified trie hints fall back to
  the complete sparse-index search (#775).
- Cancellation remains attached to cloud lease acquisition, filesystem writer
  locks recover safely after process death, and cloud conditional-read headers
  are preserved through provider requests (#868).

### Upgrade and rollback

- Upgrading from `0.3.2` to `0.4.0` requires a logical export and import into
  a new local database or cloud prefix. FORMAT 8 rejects older database
  formats, and cloud catalog v3 rejects other catalog versions; there is no
  in-place migration.
- Preserve the original database directory and cloud prefix for rollback.
  Rollback requires restoring that copy and running `0.3.2`; older binaries
  must not open data written by `0.4.0`.
- Applications implementing custom storage backends must update their
  implementations for the source-breaking integration interfaces. Applications
  with exhaustive `MidgeError` matches must handle `OutcomeUnknown`.

## [0.3.2] - 2026-10-07

### Added

- Optional `OpenOptionsBuilder::open_timeout(Duration)` bounds one startup
  attempt across lease acquisition, recovery, and runtime admission. The
  default remains unbounded; timed-out work retains ownership until it settles.
- Metadata publication and recovery work diagnostics, with controlled benchmark
  profiles for checkpoint cost, write pressure, and cold recovery.

### Fixed

- Invalidate cloud transactions after lease loss: point reads, new scans, and
  the next advance of an active iterator return `MidgeError::Fenced`. Reads
  recheck authority after blocking I/O, before exposing its result. A successor
  can reclaim remote SSTs pinned only by the predecessor's process.
- Preserve renewed monotonic lease validity when a watchdog resumes with an
  older deadline, and preserve bounded cloud lease-read retries.
- Surface terminal fencing to stalled admission and flush callers. Explicit
  cloud flush barriers progress safely through retry and compaction pressure.
- Carry the initiating manual compaction deadline through queueing, computation,
  name reservation, upload, and metadata publication; retain data and authority
  when a late result cannot establish safe cleanup.
- Route only real compaction caller responses, retain optional WAL cleanup
  during shutdown, and report clean filesystem lease release accurately.
- Bound cloud WAL coverage and warm recovery key reconstruction without
  weakening exact SST coverage or conservative replay fallback.
- Preserve committed YCSB key inventories and count successful completed work
  for benchmark and soak progress.

### Upgrade and rollback

- Database FORMAT 4, SST V4, CLI JSON schema version 1, and cloud control formats
  are unchanged from `0.3.1`. Rust API additions preserve existing call sites
  and error variants; cloud reads after lease loss now explicitly return
  `Fenced`. Applications must discard those transactions and reopen under a
  healthy writer. See the [migration guide](docs/operations/migration-guide.md).
- No offline export/import is required for a `0.3.1` database. Stop writes,
  complete shutdown, preserve a verified database/prefix copy, and qualify
  recovery on a separate copy before cutover.
- Rollback is supported with constraints: restore the preserved pre-upgrade
  copy and use `0.3.1`. Salvage-mutated databases are excluded; writes after the
  preserved copy require separate reconciliation. The older binary also
  restores the lease, progress, and read-authority defects fixed here.

### Known risks

- Midge remains pre-1.0 and single-process. Sqrzl continuously qualifies provider
  protocols; deployment-specific credentials, network policy, quotas, and
  capacity still require application qualification.
- Full-manifest checkpoint cost and sustained write-pressure/cold-recovery
  profiling remain follow-up work in #752, #753, and #754. This release does not
  change the checkpoint policy or promise production latency bounds.

## [0.3.1] - 2026-10-02

### Fixed

- Reject expired writer authority synchronously and recheck it after blocking
  preparation before subsequent WAL, metadata, catalog, DDL, and cleanup work.
- Treat epoch-regressed cloud WAL as a salvage replay hole; persist the complete
  unreplayed sequence floor before quarantining sources or retiring catalog entries.
- Make interrupted restore attempts retryable using unique attempt-owned stages,
  and reject overlapping database, backup artifact, and restore paths before mutation.
- Carry CloudAck memory-contention provenance with its failed reservation so
  concurrent catalog work cannot erase retry classification.

### Changed

- Index resident transaction intents, merge spilled point sources with a heap,
  and sweep range tombstones during forward and reverse scans.
- Retain bounded SST reader and decoded-block locality during cloud WAL coverage
  probes. Proof failures continue to fall back conservatively to WAL replay.

### Upgrade and rollback

- Public Rust signatures, error variants, CLI JSON schema version 1, database
  FORMAT 4, SST V4, and cloud control formats are unchanged from `0.3.0`.
  Stop writes, complete shutdown, preserve a verified copy, and test recovery
  on a separate copy before upgrading. See the [migration guide](docs/operations/migration-guide.md).
- Rollback is supported with constraints: use the preserved pre-upgrade database
  and `0.3.0`. Salvage-mutated databases are excluded from rollback claims;
  writes after the preserved copy require separate reconciliation.

### Known risks

- Midge remains pre-1.0 and single-process. Spilled point reads still probe
  matching spill runs; recovery reader caches are cleared at checkpoints.
  Qualify application-specific memory, transaction, and cloud workloads.
- Full-manifest checkpoints still amplify cumulative bytes as SST cardinality
  grows. #670 was measured and deferred; no checkpoint policy change ships.

## [0.3.0] - 2026-09-29

### Added

- Versioned `midge verify --json` success and error output as schema version 1,
  with operator guidance and full-shape compatibility regressions.

### Changed

- Provider-backed cloud metadata now commits immutable control-file generations
  through a version 2 lease descriptor. The version 2 DDL registry is fenced to
  the successor's lease epoch before recovery or serving requests. Legacy
  provider-backed prefixes cannot be opened in place by this release.
- Default block-cache LRU admits concurrent shard reads and samples repeat-hit
  recency; its first hit after admission still refreshes recency. TinyLFU and
  CLOCK-Pro retain per-hit updates. Cache accounting charges eight additional
  bytes per resident entry.

### Fixed

- Persist newly created database directories before startup writes and reject
  unsafe rooted directory layouts.
- Check complete manifest and SST key bounds against decoded SST entries during
  storage verification, preventing a healthy verdict for hidden persisted keys.
- Keep prior SST coverage values charged until replacement during cloud WAL
  replay and avoid copying WAL payloads for coverage probes.
- Bootstrap a fresh provider-backed cloud database with a complete committed
  metadata generation before recovery. Interrupted pre-commit attempts can
  retry with the same empty cache; unproved local or remote history still fails
  closed.
- Keep the writer lease until cloud WAL uploads and prune workers exit, even
  when shutdown times out while an upload remains blocked. Retry a failed
  lease release using its original epoch after local write authority is closed.

### Upgrade and rollback

- Local database FORMAT 4 and SST V4 are unchanged. Stop writes, complete
  shutdown, and preserve a verified database copy before upgrading from
  `0.2.0`; use `midge verify` and application recovery tests on a separate copy.
  Consumers of earlier unversioned CLI JSON must recognize schema version 1.
- Provider-backed cloud databases with legacy lease and mutable metadata
  require offline logical export using `0.2.0` and import with `0.3.0` into a
  new empty prefix and fresh local cache. Preserve application metadata needed
  to reconstruct TTL expiration. See the [migration guide](docs/operations/migration-guide.md).
- Rollback is supported with constraints: restore the preserved pre-upgrade
  local database or original cloud prefix with `0.2.0`. Binary rollback against
  a `0.3.0` cloud prefix is unsupported; writes after cutover need separate
  reconciliation.

### Known risks

- Midge remains pre-1.0 and single-process. The block-cache change improves
  cache-local read scaling, but paired synthetic Engine diagnostics did not
  establish an end-to-end latency gain and recorded higher sampled p99 in
  some workloads. Review the [support matrix](docs/development/support-matrix.md)
  and qualify deployment-specific cloud configuration and capacity.

## [0.2.0] - 2026-09-27

### Added

- Consistent-cut backup and restore.
- Automatic repair of underfull overlapping L1+ SST levels. Reads stay
  conservative until the replacement set is durably published.

### Changed

- Narrowed the crate surface to canonical re-exports and the prelude. The
  previously doc-hidden implementation modules and test hooks are now private
  or available only through the non-default `internal-testing` feature; they
  were not stable API.
- Database FORMAT 4 stores manifest key bounds as hex strings. FORMAT 3
  databases remain readable and are upgraded to FORMAT 4 in place on writable
  open; both formats use SST V4.
- Large same-level overlap repairs use bounded, non-authoritative local scratch
  runs. Capacity or I/O failures leave the original SST set authoritative.

### Fixed

- Hardened WAL sealing, lease fencing, recovery, manifest publication, and
  compaction cleanup across failure and restart boundaries.
- Avoided rebuilding SST read metadata for manifest changes that do not alter
  the file set.

### Upgrade and rollback

- Stop writers, complete shutdown, and preserve a verified copy of the entire
  database directory and relevant cloud prefix before upgrading from `0.1.1`.
  Test the upgrade against a separate copy first. A writable `0.2.0` open
  upgrades a FORMAT 3 database marker to FORMAT 4 in place.
- Rollback is supported with constraints: restore the pre-upgrade copy and use
  the prior binary. Directly opening a database that `0.2.0` has writable-opened
  with `0.1.1` is unsupported. Writes made after the preserved copy was taken
  are not present in that rollback copy.

### Known risks

- Midge remains pre-1.0 and single-process. Review the support matrix for the
  qualified topology and runtime guarantees before production use.

## [0.1.1] - 2026-09-13

### Fixed

- WAL fsync and rotation now use one explicit transition protocol across the
  filesystem writer, durability coordinator, sequence frontiers, sealed-segment
  ownership, accounting, health, and waiter completion. Assertion-only and
  empty synchronous transactions can no longer advance only the actor's
  generation and strand the following buffered batch.
- A WAL whose active file was sealed but whose replacement writer could not be
  installed now enters a deterministic fenced state. Subsequent durable writes
  are rejected before sequence allocation or memtable mutation, the sealed
  segment is retained, and restart recovery replays the accepted durable prefix.
- CloudAsync sealing retains every successfully rotated segment in inflight and
  upload-backlog ownership when coordinator or later bookkeeping fails. Pending
  accounting is settled, affected waiters fail exactly once, and restart
  recovery resumes the retained upload obligation.
- WAL transition preflight failures restore the reversible actor state, local
  disk admission failures before the first spilled WAL frame remain retryable,
  and stale-writer authority failures fence further durable work.
- Runtime configuration rejects local/cloud WAL policy switches before applying
  any other requested fields, preserving the atomic update contract.

### Changed

- Development and stress qualification now consume the published
  `cntryl-stress` crate instead of a repository-local path dependency. This does
  not change the runtime dependency graph of `cntryl-midge`.

### Upgrade and rollback

- This patch does not change the public API, error variants, WAL records,
  manifest data, SST format, or database format. After a clean shutdown,
  existing `0.1.0` databases and cloud prefixes can be opened directly with
  `0.1.1`.
- Rollback to `0.1.0` is supported after a clean `0.1.1` shutdown because this
  patch writes the same persisted formats. Preserve the database directory and
  cloud prefix before changing binaries as required by the general migration
  procedure.

### Known risks

- Midge intentionally sacrifices in-process write availability after an
  ambiguous WAL transition. The actor reports degraded/fenced health and
  requires restart recovery rather than risking an acknowledgement that the
  surviving persistence state cannot prove.
- A failure after durability is completely committed but before the operation
  returns can still be reported as a false negative. Retrying must remain
  idempotent; the implementation does not report success before durability.

## [0.1.0] - 2026-09-10

### Changed

- The derived compaction memory pool now uses 20% rather than 10% of the total
  engine memory budget (still capped at 256 MiB). This keeps bounded remote SST
  publication live under the default four-file merge fan-in; the total engine
  budget is unchanged, so automatic memtable and read-cache capacity adjust
  downward accordingly.
- Strict WAL acknowledgement, remote DDL authority calls, and direct manifest mirroring now
  share a deadline derived from when the caller began waiting, instead of
  restarting a full `storage_io_timeout` on every round trip. Deployments on
  degraded providers may now see `MidgeError::Timeout` naming the storage step
  where earlier releases blocked longer. Callerless flush and maintenance work
  retain their own retry lifecycles; compaction publication does not yet have one
  aggregate deadline across all provider operations.
- A cloud WAL acknowledgement whose callers have all abandoned their requests now
  continues as callerless durability work. Once a sealed WAL segment is accepted,
  publication failures requeue it so an inflight frontier gap cannot strand later
  strict waits. A newer dependent waiter's remaining budget prevents an expired
  older waiter from prematurely failing it. Background CloudAsync publication
  remains callerless as before.
- Timed-out column-family reclamation remains retained and is retried by idle
  maintenance until authoritative manifest publication succeeds; physical SST
  deletion begins only afterward. The retry deadline pauses under online
  verification rather than spinning the event loop and receives a bounded
  fairness slot under sustained request load.
- Cloud WAL pruning now runs off the event loop behind the metadata-publication
  gate. It proves an exact committed metadata snapshot and its referenced SSTs
  before conditionally retiring catalog authority, retains WAL on missing,
  mismatched, or timed-out proof, and rotates candidates so one unverifiable low
  segment cannot starve later safe cleanup.
- Ambiguous remote DDL compare-exchange outcomes retain the durable prepare and
  fence writes, flushes, and compactions until the operation ID is positively
  observed in authority state.
- Draining the CloudAsync WAL upload backlog validates the writer lease once per
  pass rather than once per segment. Durable fencing is unchanged: the
  publication catalog's epoch check and compare-exchange remain authoritative.

### Added

- `RuntimeMetricsSnapshot::abandoned_runtime_requests_total` and
  `RuntimeMetricsSnapshot::late_runtime_responses_total` report callers that
  stopped waiting and responses that arrived with no caller left. They diagnose
  aggregate runtime-timeout behavior across routed and inline transaction paths;
  because they are process-wide and late responses include errors, they do not
  identify the outcome of an individual timed-out mutation.

### Fixed

- Cloud compaction partitions now leave enough of the shared maintenance pool
  for live merge inputs. Transient SST-upload failures no longer leave L0
  recovery repeatedly failing publication until writers time out.
- A response arriving after its caller gave up no longer blocks the event loop on
  the tombstone mutex that timing-out callers contend for.
- Pending requests are now failed reliably when the event loop panics: the
  submission gate is closed before the pending table is drained, so a caller
  submitting concurrently is failed rather than left to wait out its full
  response timeout.

- **Breaking:** cloud provider enum variants now contain private-field typed
  AWS, Azure, GCS, OCI, and generic S3-compatible configurations. Cloud
  locations normalize surrounding prefix slashes, and `OpenOptions::build`
  performs automatic side-effect-free structural validation. See the
  [migration guide](docs/operations/migration-guide.md).
- **Breaking:** database FORMAT 3 now requires SST V4. V4 uses a fixed,
  self-identifying checksummed footer, mandatory checksummed block trailers,
  exact block-handle validation, and explicit TTL presence. FORMAT 1/2 and SST
  V1-V3 require logical export with the old binary and import into a new
  database; there is no in-place migration or legacy fallback. See the
  [FORMAT 3 migration](docs/operations/migration-guide.md).
- **Breaking:** cloud WAL recovery now trusts only publication catalog v1 and
  epoch-scoped objects. Prefixes containing the older segment-only layout, or
  epoch-scoped objects without a valid catalog, fail startup rather than
  guessing publication authority. There is no in-place migration; export with
  a compatible binary and import into a new prefix as described in the
  [cloud WAL migration](docs/operations/migration-guide.md).
- Synchronous runtime operations now have a bounded response wait. The default
  is 60 seconds with the default storage I/O timeout and is configurable with
  `runtime_response_timeout`; when it expires, Midge returns
  `MidgeError::Timeout` without cancelling work already accepted by the runtime.
  Treat a timed-out mutation as outcome-unknown until runtime and recovery
  evidence establish its result.
- `drop_column_family` now refuses to discard committed data still present in
  the active memtable and returns `MidgeError::Busy`. Callers must flush and
  retry, or explicitly opt into data loss with
  `drop_column_family_discarding_unflushed`.
- Scan iterators retain stable SST handles for the scan lifetime on supporting
  filesystem backends and expose explicit active, exhausted, and failed
  states. Terminal read errors remain sticky instead of becoming clean
  exhaustion; path-only backends fail visibly if the backing path disappears.
- Provider-backed cloud storage now defaults to one bucket/container and one
  database prefix. Advanced deployments can route WAL, SST, and control
  objects separately with `CloudStorageTopology` and `OpenOptions::cloud_multi`.
- Option construction now rejects invalid memtable limits, zero transaction
  pools, invalid cloud write policies, invalid lease skew tolerances, and a
  runtime response timeout that does not enclose the storage I/O timeout.
  Scans with an explicit start key greater than the end key now return
  `MidgeError::InvalidArgument`.

### Added

- `Transaction::assert_value` provides an opt-in, ABA-safe value precondition.
  It checks the frozen transaction snapshot and rejects any later point or
  covering range mutation before commit serialization, regardless of the
  transaction's ambient conflict policy. Assertion reservations share the
  bounded transaction memory pool and can return `MidgeError::ResourceLimit`.
- Public `EngineMetrics` and `StorageVerifier` facades, including bounded
  runtime-metrics capture, plus explicit `IteratorState` reporting.
- Lease-loss notification and clock-safety controls through `on_lease_loss`,
  `lease_clock_skew_tolerance`, and `ttl_clock`.
- Read-only cloud location/topology preflight with an overall deadline,
  topology deduplication, bounded range reads, and serializable redacted
  readiness reports. Preflight does not qualify write, CAS, fencing, or delete
  permissions; Sqrzl remains authoritative for mutation semantics.
- Initial release of Midge embedded LSM database
- Actor-based concurrency model for deterministic execution
- Cloud-native storage support (S3, Azure Blob, GCS, OCI)
- Three storage modes: Memory, Local, Cloud
- Explicit durability guarantees (sync, buffered, best_effort)
- Snapshot isolation with MVCC
- Column family support
- Range queries with prefix scans
- Bloom filters (SST-level and block-level)
- Block cache with LRU/TinyLFU/CLOCK-Pro policies
- Leveled compaction strategy
- WAL with configurable durability policies
- Comprehensive metrics and telemetry
- Tiered benchmarking suite (Tier1-4)
- YCSB workload support
- Cross-platform support (Linux, Windows, macOS)
- Startup recovery metrics API: `Engine::get_recovery_metrics()`
- Runtime recovery metrics snapshot path (`GetRecoveryMetrics`) for WAL and intent-log replay visibility
- Integration coverage for recovery metrics API, including deterministic `intent_log.yaml` replay fixture

### Fixed

- Durability acknowledgements now remain tied to their covering persistence
  barrier: concurrent strict commits may share one physical fsync, but no
  caller succeeds before that barrier completes successfully.
- Cloud WAL upload, publication, takeover, and recovery now preserve writer
  fencing and fail closed on ambiguous or stale publication state.
- Shutdown retains writer fencing while accepted durability work is still
  draining, including after the caller's shutdown deadline expires.
- WAL replay, manifest publication, flush/compaction cleanup, and column-family
  DDL now preserve committed state across their failure and recovery paths.
- TTL expiry is a nondestructive visibility decision until compaction can prove
  that physical reclamation is safe for every active snapshot.

### Upgrade and rollback

- Rollback is unsupported within a database or cloud prefix after the new
  persisted formats have been written. Preserve the old database or prefix and
  use its compatible binary as the rollback target. Follow the logical
  export/import procedures in the [migration guide](docs/operations/migration-guide.md)
  before switching traffic.

### Documentation

- Architecture guide
- Recovery and durability guide
- Performance tuning guide
- Cloud setup guide
- API guide
- Testing guide
- Benchmarking guide
- README example for recovery metrics usage
- Recovery internals observability section for startup replay counters
- support matrix, format compatibility policy, and release policy docs
- operator runbook and release checklist
- Consolidated durability documentation around the canonical transaction durability contract
- Trimmed duplicated positioning/readiness documentation and refreshed storage-mode overview language
- Defined Sqrzl as the authoritative self-contained cloud qualification
  environment, with manual real-cloud testing used to validate emulator fidelity
  and deployment assumptions.

### Removed

- Unsupported legacy SST codec identifiers and the nonshipping compression
  fast-accept heuristic. Unknown or removed codec identifiers now fail closed.
- The mandatory three-location `CloudStorageBuckets` API.
- Orphaned internal `SeqnoAllocActor` source file that was not compiled into the runtime actor module
- Empty/redundant integration test files and duplicate engine initialization coverage

### Rollback

- This is the first published release. Rollback to an unpublished build has no
  supported in-place compatibility contract; preserve a backup or export data
  before changing binaries.

### Known risks

- Midge remains pre-1.0 and single-process. Production suitability is limited
  to the capabilities and qualification conditions in the support matrix; API,
  operational, and on-disk compatibility may change in a future 0.x minor release.

[0.13.0]: https://github.com/cntryl/midge/compare/v0.12.1...v0.13.0
[0.12.1]: https://github.com/cntryl/midge/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/cntryl/midge/compare/v0.11.10...v0.12.0
[0.11.10]: https://github.com/cntryl/midge/compare/v0.11.9...v0.11.10
[0.11.9]: https://github.com/cntryl/midge/compare/v0.11.8...v0.11.9
[0.11.8]: https://github.com/cntryl/midge/compare/v0.11.7...v0.11.8
[0.11.7]: https://github.com/cntryl/midge/compare/v0.11.6...v0.11.7
[0.11.6]: https://github.com/cntryl/midge/compare/v0.11.5...v0.11.6
[0.11.5]: https://github.com/cntryl/midge/compare/v0.11.4...v0.11.5
[0.10.0]: https://github.com/cntryl/midge/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/cntryl/midge/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/cntryl/midge/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/cntryl/midge/compare/v0.6.2...v0.7.0
[0.6.1]: https://github.com/cntryl/midge/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/cntryl/midge/compare/v0.5.3...v0.6.0
[0.3.0]: https://github.com/cntryl/midge/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/cntryl/midge/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/cntryl/midge/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/cntryl/midge/releases/tag/v0.1.0
