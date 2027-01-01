use super::*;
use crate::{MemoryBudget, SharedMemoryBudget};
use cntryl_midge_core::simulation::crash_fs::{Fault, FaultEffect, FaultError, FaultId, FaultOp};
use cntryl_midge_storage::object_store::{Failure, Fate, Operation, RequestId};
use std::sync::atomic::{AtomicU64, Ordering};

const MIB: usize = 1024 * 1024;

struct CloudRestart {
    clock: SimulatedClock,
    private: CrashDevice,
    objects: SimulatedObjectStore,
}

impl CloudRestart {
    fn new() -> Self {
        Self {
            clock: SimulatedClock::new(),
            private: CrashDevice::new(),
            objects: SimulatedObjectStore::versioned(Schedule::Eager),
        }
    }

    fn options(&self, path: &Path) -> crate::OpenOptionsBuilder {
        OpenOptions::cloud_simulated(path, "shared", "db")
            .memory_budget(MemoryBudget::Bytes(128 * MIB))
            .background_compaction(false)
            .lease_ttl(std::time::Duration::from_mins(2))
            .filesystem_for_testing(Arc::new(self.private.fs()))
            .object_store_for_testing(Arc::new(self.objects.process()))
            .lease_clock_for_testing(Arc::new(self.clock.clone()))
    }

    fn crash(&mut self, writer: Engine) {
        // Shutdown may checkpoint the entire tail. Capture both devices
        // before dropping the engine and reopen on the isolated crash cut.
        self.private = self.private.fork();
        let image = self.objects.image();
        assert!(image.objects.keys().all(|name| !name.starts_with("sst/")));
        self.objects = SimulatedObjectStore::from_image(Schedule::Eager, &image);
        self.clock = self.clock.fork();
        drop(writer);
        self.private.power_loss(1);
        self.clock.advance(std::time::Duration::from_hours(1));
    }
}

#[test]
fn should_recover_across_many_timely_requests_when_open_has_no_deadline() -> MidgeResult<()> {
    use std::time::Duration;

    // Arrange
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let seed = Engine::open(cloud.options(directory.path()).build()?)?;
    for index in 0_u8..8 {
        let mut write = seed.begin_tx(0, TransactionMode::ReadWrite)?;
        write.put(vec![index], vec![index; 512], None)?;
        write.commit(WriteOptions::strict())?;
    }
    cloud.crash(seed);
    cloud.private = CrashDevice::new();
    let io_timeout = Duration::from_millis(200);
    cloud.objects.delay_requests("", Duration::from_millis(10));
    let options = cloud
        .options(directory.path())
        .storage_io_timeout(io_timeout)
        .build()?;

    // Act
    let start = Instant::now();
    let mut recovered = Engine::open(options)?;
    let elapsed = start.elapsed();
    cloud.objects.delay_requests("", Duration::ZERO);

    // Assert
    assert!(elapsed > io_timeout);
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    for index in 0_u8..8 {
        assert_eq!(
            read.get(&[index])?.as_deref(),
            Some([index; 512].as_slice())
        );
    }
    drop(read);
    recovered.shutdown(TIMEOUT)
}

struct FailPreparedCloudTableRead(SimulatedObjectStore);

impl std::fmt::Debug for FailPreparedCloudTableRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailPreparedCloudTableRead")
            .finish_non_exhaustive()
    }
}

impl crate::runtime::StartupObserver for FailPreparedCloudTableRead {
    fn observe(&self, event: crate::runtime::StartupEvent) {
        if matches!(event, crate::runtime::StartupEvent::LeaseAcquired { .. }) {
            let key = "sst/*.sst".to_owned();
            let operation = Operation::RangeRead;
            let occurrence = self
                .0
                .trace()
                .iter()
                .filter(|(request, _)| request.operation == operation && request.key == key)
                .count() as u64;
            self.0.set_schedule(Schedule::Scripted(
                [(
                    RequestId {
                        operation,
                        key,
                        occurrence,
                    },
                    Fate::FailBefore(Failure::Transport),
                )]
                .into(),
            ));
        }
    }
}

#[test]
fn should_expire_an_unadmitted_cloud_grant_when_selected_view_installation_fails() -> MidgeResult<()>
{
    // Arrange: make the durable row depend on a selected remote table.
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let mut seed = Engine::open(cloud.options(directory.path()).build()?)?;
    let cf = seed.get_column_family("default").unwrap();
    let mut write = seed.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    write.put(b"selected".to_vec(), b"value".to_vec(), None)?;
    write.commit(WriteOptions::strict())?;
    seed.flush_cf(&cf)?;
    seed.shutdown(TIMEOUT)?;
    drop(seed);
    cloud.private = CrashDevice::new();
    let observer = Arc::new(FailPreparedCloudTableRead(cloud.objects.clone()));

    // Act: fail the first table range after acquisition, then immediately
    // reopen a separate cache without advancing the simulated clock.
    let failed = Engine::open(
        cloud
            .options(directory.path())
            .startup_observer_for_testing(observer)
            .build()?,
    );
    assert!(failed.is_err(), "the selected view must fail to install");
    assert!(cloud.objects.trace().iter().any(|(request, fate)| {
        request.operation == Operation::RangeRead
            && request.key == "sst/*.sst"
            && *fate == Fate::FailBefore(Failure::Transport)
    }));
    cloud.objects.set_schedule(Schedule::Eager);
    cloud.private = CrashDevice::new();
    let mut reopened = Engine::open(cloud.options(directory.path()).build()?)?;

    // Assert: the failed view did not leave a live lease or alter the row.
    let read = reopened.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"selected")?.as_deref(), Some(b"value".as_slice()));
    drop(read);
    reopened.shutdown(TIMEOUT)
}

struct FixedLeaseClock(AtomicU64);

impl crate::Clock for FixedLeaseClock {
    fn now_millis(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[test]
fn should_skip_selected_wal_reads_for_a_fresh_cache_while_the_grant_is_live() -> MidgeResult<()> {
    // Arrange: commit a row that only the selected WAL contains.
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let (start, ttl_secs, skew_secs) = (1_000, 120, 3);
    let lease_boundary = start + (ttl_secs + skew_secs) * 1_000;
    let clock = Arc::new(FixedLeaseClock(start.into()));
    let options = |cloud: &CloudRestart| {
        cloud
            .options(directory.path())
            .lease_clock_for_testing(clock.clone())
            .lease_ttl(std::time::Duration::from_secs(ttl_secs))
            .lease_clock_skew_tolerance(std::time::Duration::from_secs(skew_secs))
            .build()
    };
    let incumbent = Engine::open(options(&cloud)?)?;
    let mut write = incumbent.begin_tx(0, TransactionMode::ReadWrite)?;
    write.put(b"wal-only".to_vec(), b"acknowledged".to_vec(), None)?;
    write.commit(WriteOptions::strict())?;
    cloud.private = CrashDevice::new();
    clock.0.store(lease_boundary, Ordering::Relaxed);
    let before = cloud.objects.image();
    let first_request = cloud.objects.trace().len();
    let wal_reads_since = |first_request| {
        cloud.objects.trace()[first_request..]
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::RangeRead && request.key.starts_with("wal/")
            })
            .count()
    };

    // Act: try at the inclusive lease boundary, then just after it.
    let denied = Engine::open(options(&cloud)?);
    assert!(matches!(denied, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(wal_reads_since(first_request), 0);
    assert_eq!(cloud.objects.image().objects, before.objects);
    let takeover_request = cloud.objects.trace().len();
    clock.0.store(lease_boundary + 1, Ordering::Relaxed);
    let mut reopened = Engine::open(options(&cloud)?)?;

    // Assert: the eligible open verifies WAL and recovers the same row.
    assert!(wal_reads_since(takeover_request) > 0);
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(
        read.get(b"wal-only")?.as_deref(),
        Some(b"acknowledged".as_slice())
    );
    drop(read);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_reduce_selected_wal_range_requests_when_the_recovery_window_is_larger() -> MidgeResult<()>
{
    // Arrange: preserve one sealed transaction independently of its cache.
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let writer = Engine::open(cloud.options(directory.path()).build()?)?;
    let value = vec![17; 240 * 1024];
    let mut write = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    write.put(b"range".to_vec(), value.clone(), None)?;
    let through = write.commit_with_sequence(WriteOptions::strict())?;
    cloud.crash(writer);
    let image = cloud.objects.image();

    // Act: recover exactly the same selected history under two allowances.
    let mut counts = Vec::new();
    for (mib, window) in [(4, 64 * 1024), (64, MIB)] {
        cloud.private = CrashDevice::new();
        cloud.objects = SimulatedObjectStore::from_image(Schedule::Eager, &image);
        let opts = cloud
            .options(directory.path())
            .cloud_wal_recovery_memory_budget(mib * MIB)
            .build()?;
        let mut recovered = Engine::open(opts)?;
        counts.push(
            cloud
                .objects
                .trace()
                .iter()
                .filter(|(request, _)| {
                    request.operation == Operation::RangeRead && request.key.starts_with("wal/")
                })
                .count(),
        );

        // Assert: both admissions checkpoint the selected row and stay charged.
        let metrics = recovered.metrics();
        let memory = metrics.cloud_wal_recovery_memory().unwrap();
        assert_eq!(memory.read_window_bytes, window);
        assert!(memory.peak_accounted_bytes <= memory.allowance_bytes);
        assert_eq!(
            metrics.get_runtime_metrics()?.manifest_flush_frontiers[&0],
            Some(through)
        );
        let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
        assert_eq!(read.get(b"range")?.as_deref(), Some(value.as_slice()));
        drop(read);
        recovered.shutdown(TIMEOUT)?;
    }
    assert!(counts[0] >= counts[1] + 9, "WAL range counts: {counts:?}");
    Ok(())
}

// The first unlink after cache admission is the verified checkpoint's
// scratch output. Its random immutable name is only known once staged.
struct BlockCheckpointUnlink {
    private: CrashDevice,
    fault: std::sync::OnceLock<FaultId>,
}

impl std::fmt::Debug for BlockCheckpointUnlink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCheckpointUnlink")
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

fn unlink_fault(path: String) -> Fault {
    Fault {
        op: FaultOp::RemoveFile,
        path,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    }
}

impl crate::runtime::StartupObserver for BlockCheckpointUnlink {
    fn observe(&self, event: crate::runtime::StartupEvent) {
        if matches!(event, crate::runtime::StartupEvent::LeaseAcquired { .. }) {
            self.fault
                .set(self.private.inject(unlink_fault(String::new())))
                .unwrap();
        }
    }
}

fn failed_checkpoint_unlink(path: &Path) -> MidgeResult<(CloudRestart, String)> {
    let mut cloud = CloudRestart::new();
    let writer = Engine::open(cloud.options(path).build()?)?;
    let mut tx = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(b"scratch".to_vec(), vec![17; 240 * 1024], None)?;
    let through = tx.commit_with_sequence(WriteOptions::strict())?;
    cloud.crash(writer);
    let observer = Arc::new(BlockCheckpointUnlink {
        private: cloud.private.clone(),
        fault: std::sync::OnceLock::new(),
    });
    let mut recovered = Engine::open(
        cloud
            .options(path)
            .startup_observer_for_testing(observer.clone())
            .cloud_wal_recovery_memory_budget(4 * MIB)
            .build()?,
    )?;
    assert!(cloud.private.fired(*observer.fault.get().unwrap()));
    let metrics = recovered.metrics().get_runtime_metrics()?;
    assert_eq!(metrics.manifest_flush_frontiers[&0], Some(through));
    let layout = recovered.metrics().get_storage_layout()?;
    let name = layout
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .next()
        .unwrap()
        .name
        .clone();
    let retained = cloud.private.files()[&name].len() as u64;
    assert!(retained > 0);
    assert!(
        metrics
            .local_storage
            .unwrap()
            .usage
            .flush_staging_reserved_bytes
            >= retained
    );
    recovered.shutdown(TIMEOUT)?;
    Ok((cloud, name))
}

#[test]
fn should_retry_checkpoint_scratch_unlink_when_the_selected_remote_table_is_identical(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let (cloud, name) = failed_checkpoint_unlink(path)?;
    let expected = cloud.private.files()[&name].clone();
    let fault = cloud.private.inject(unlink_fault(name.clone()));

    // Act
    let mut blocked = Engine::open(cloud.options(path).build()?)?;
    let usage = blocked
        .metrics()
        .get_runtime_metrics()?
        .local_storage
        .unwrap()
        .usage;
    blocked.shutdown(TIMEOUT)?;
    drop(blocked);
    let retained = cloud.private.files().get(&name).cloned();
    let mut recovered = Engine::open(cloud.options(path).build()?)?;

    // Assert
    assert!(
        cloud.private.fired(fault),
        "restart must retry the failed unlink"
    );
    assert_eq!(retained.as_ref(), Some(&expected));
    assert_eq!(usage.startup_residue_bytes, expected.len() as u64);
    assert!(!cloud.private.files().contains_key(&name));
    let metrics = recovered.metrics().get_runtime_metrics()?;
    assert_eq!(
        metrics.local_storage.unwrap().usage.startup_residue_bytes,
        0
    );
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(
        read.get(b"scratch")?.as_deref(),
        Some(vec![17; 240 * 1024].as_slice())
    );
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_keep_checkpoint_scratch_when_a_replacement_has_the_same_length() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let (mut cloud, name) = failed_checkpoint_unlink(path)?;
    let mut files = cloud.private.files();
    files.get_mut(&name).unwrap()[0] ^= 1;
    cloud.private = CrashDevice::with_files(&files);

    // Act
    let mut recovered = Engine::open(cloud.options(path).build()?)?;
    let usage = recovered
        .metrics()
        .get_runtime_metrics()?
        .local_storage
        .unwrap()
        .usage;

    // Assert
    assert_eq!(cloud.private.files()[&name], files[&name]);
    assert_eq!(usage.startup_residue_bytes, files[&name].len() as u64);
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(
        read.get(b"scratch")?.as_deref(),
        Some(vec![17; 240 * 1024].as_slice())
    );
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_recover_every_accepted_large_key_when_a_strict_commit_crashes_before_flush(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let open = |cloud: &CloudRestart| {
        Engine::open(
            cloud
                .options(directory.path())
                .memory_budget(MemoryBudget::Bytes(64 * MIB))
                .local_storage_budget(128 * MIB as u64)
                .build()?,
        )
    };
    let writer = open(&cloud)?;
    let key = vec![b'k'; MIB];
    let before = writer.cloud_durable_sequence()?;
    let files = cloud.private.files();
    let mut txn = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    txn.put(key.clone(), b"v".to_vec(), None)?;

    // Act
    let committed = txn.commit_with_sequence(WriteOptions::strict());
    let after = writer.cloud_durable_sequence()?;
    cloud.crash(writer);

    // Assert
    let expected = match committed {
        Ok(sequence) => {
            assert!(after >= sequence);
            Some(b"v".as_slice())
        }
        Err(MidgeError::ResourceLimit(_)) => {
            assert_eq!(after, before);
            assert_eq!(cloud.private.files().get("ROOT"), files.get("ROOT"));
            assert!(cloud
                .objects
                .keys()
                .iter()
                .all(|name| !name.starts_with("wal/")));
            None
        }
        Err(error) => return Err(error),
    };
    let mut recovered = open(&cloud)?;
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(&key)?.as_deref(), expected);
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_refuse_checkpoint_staging_when_recovered_private_wal_uses_the_remaining_disk(
) -> MidgeResult<()> {
    use cntryl_midge_table::memtable::size_bound::{
        flush_staging_bytes, point_bytes, FIXED_SST_BYTES,
    };

    // Arrange: keep a sealed private segment that was never uploaded. Its SST
    // fits the requested working limit only when the WAL is ignored.
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut cloud = CloudRestart::new();
    let writer = Engine::open(
        cloud
            .options(path)
            .cloud_write_policy(crate::CloudWritePolicy {
                wal_seal_max_pending_writes: 1,
                ..Default::default()
            })
            .build()?,
    )?;
    let key = b"recover";
    let value = vec![17; 224 * 1024];
    let mut tx = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value.clone(), None)?;
    cloud.objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Transport)],
        scope: vec!["wal/".into()],
        operations: vec![Operation::Put],
    });
    tx.commit(WriteOptions::buffered())?;
    let give_up = Instant::now() + TIMEOUT;
    while !cloud
        .objects
        .trace()
        .iter()
        .any(|(id, _)| id.operation == Operation::Put && id.key.starts_with("wal/"))
    {
        assert!(
            Instant::now() < give_up,
            "the sealed segment was not uploaded"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    cloud.crash(writer);
    let retained: u64 = cloud
        .private
        .files()
        .iter()
        .filter(|(name, _)| name.starts_with("WAL-"))
        .map(|(_, bytes)| bytes.len() as u64)
        .sum();
    assert!(retained >= value.len() as u64);
    let staging = flush_staging_bytes(FIXED_SST_BYTES + point_bytes(key.len(), value.len()));
    let limit = staging + retained / 2;
    let options = cloud
        .options(path)
        .local_storage_budget(limit)
        .cloud_wal_recovery_memory_budget(4 * MIB)
        .build()?;

    // Act
    let recovered = Engine::open(options);

    // Assert: no local output or remote SST may consume the unavailable bytes.
    assert!(
        matches!(recovered, Err(MidgeError::NoSpace(_))),
        "{:?}",
        recovered.err()
    );
    assert!(cloud
        .objects
        .keys()
        .iter()
        .all(|key| !key.starts_with("sst/")));
    assert!(cloud
        .private
        .files()
        .keys()
        .all(|name| std::path::Path::new(name)
            .extension()
            .is_none_or(|ext| !ext.eq_ignore_ascii_case("sst"))));
    cloud.clock.advance(std::time::Duration::from_hours(1));
    let mut retried = Engine::open(
        cloud
            .options(path)
            .cloud_wal_recovery_memory_budget(4 * MIB)
            .build()?,
    )?;
    let read = retried.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(key)?.as_deref(), Some(value.as_slice()));
    drop(read);
    retried.shutdown(TIMEOUT)
}

#[test]
fn should_replay_a_large_accepted_row_when_it_uses_most_of_one_checkpoint() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut cloud = CloudRestart::new();
    let options = |cloud: &CloudRestart| {
        cloud
            .options(directory.path())
            .cloud_wal_recovery_memory_budget(4 * MIB)
            .build()
    };
    let writer = Engine::open(options(&cloud)?)?;
    let value = vec![17; 240 * 1024];
    let mut txn = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    txn.put(b"large".to_vec(), value.clone(), None)?;
    let sequence = txn.commit_with_sequence(WriteOptions::strict())?;
    cloud.crash(writer);

    // Act
    let mut recovered = Engine::open(options(&cloud)?)?;

    // Assert
    let metrics = recovered.metrics();
    let replay = metrics.cloud_wal_recovery_memory().unwrap();
    assert!(replay.peak_accounted_bytes <= 4 * MIB);
    let runtime = metrics.get_runtime_metrics()?;
    assert_eq!(
        runtime.manifest_flush_frontiers.get(&0).unwrap().unwrap(),
        sequence
    );
    drop(metrics);
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"large")?.as_deref(), Some(value.as_slice()));
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_refuse_an_unreplayable_commit_when_checkpoint_memory_is_explicit() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::cloud_simulated(directory.path(), "shared", "db")
        .memory_budget(MemoryBudget::Bytes(128 * MIB))
        .cloud_wal_recovery_memory_budget(4 * MIB)
        .background_compaction(false)
        .build()?;
    let mut writer = Engine::open(options.clone())?;
    let before = writer.cloud_durable_sequence()?;
    let mut txn = writer.begin_tx(0, TransactionMode::ReadWrite)?;
    txn.put(b"large".to_vec(), vec![7; 300 * 1024], None)?;

    // Act
    let result = txn.commit(WriteOptions::strict());
    let after = writer.cloud_durable_sequence()?;
    writer.shutdown(TIMEOUT)?;

    // Assert
    assert!(
        matches!(result, Err(MidgeError::ResourceLimit(_))),
        "{result:?}"
    );
    assert_eq!(after, before);
    let mut reopened = Engine::open(options)?;
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"large")?, None);
    drop(read);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_preserve_the_control_when_an_explicit_recovery_budget_cannot_admit_a_row(
) -> MidgeResult<()> {
    assert_retriable_with_larger_budget(2 * MIB)
}

#[test]
fn should_leave_the_grant_unchanged_when_a_wal_frame_exceeds_the_decoder_limit() -> MidgeResult<()>
{
    // One frame exceeds the 1 MiB decoder but fits in the remaining replay memory.
    assert_retriable_with_larger_budget(MIB + MIB / 4)
}

#[test]
fn should_leave_the_grant_unchanged_when_one_row_exceeds_the_checkpoint_limit() -> MidgeResult<()> {
    // The value fits in a frame but its encoded table bound exceeds 512 KiB.
    assert_retriable_with_larger_budget(300 * 1024)
}

fn assert_retriable_with_larger_budget(size: usize) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut cloud = CloudRestart::new();
    let engine = Engine::open(cloud.options(path).build()?)?;
    let mut txn = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let value = vec![7; size];
    txn.put(b"large".to_vec(), value.clone(), None)?;
    txn.commit(WriteOptions::strict())?;
    cloud.crash(engine);
    let before = cloud.objects.image();
    let control = cloud.objects.object("midge_primary_lease.json").unwrap();
    let small = cloud
        .options(path)
        .memory_budget(MemoryBudget::Bytes(32 * MIB))
        .cloud_wal_recovery_memory_budget(4 * MIB)
        .build()?;

    // Act
    let refused = Engine::open(small);

    // Assert
    assert!(
        matches!(refused, Err(MidgeError::ResourceLimit(_))),
        "{:?}",
        refused.err()
    );
    assert_eq!(
        cloud.objects.object("midge_primary_lease.json"),
        Some(control)
    );
    assert_eq!(cloud.objects.image().objects, before.objects);
    cloud.private = CrashDevice::new();
    let mut recovered = Engine::open(cloud.options(path).build()?)?;
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"large")?.as_deref(), Some(value.as_slice()));
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_stream_complete_transactions_when_the_tail_exceeds_replay_memtable_space(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut cloud = CloudRestart::new();
    let writer = Engine::open(cloud.options(path).build()?)?;
    let mut through = 0;
    for index in 0..12_u8 {
        let mut txn = writer.begin_tx(0, TransactionMode::ReadWrite)?;
        txn.put(vec![index], vec![index; 160 * 1024], None)?;
        through = txn.commit_with_sequence(WriteOptions::strict())?;
    }
    cloud.crash(writer);
    let small = cloud
        .options(path)
        .memory_budget(MemoryBudget::Bytes(32 * MIB))
        .cloud_wal_recovery_memory_budget(4 * MIB)
        .build()?;

    // Act
    let mut recovered = Engine::open(small)?;
    let metrics = recovered.metrics();
    let runtime = metrics.get_runtime_metrics().unwrap();
    let replay = metrics.cloud_wal_recovery_memory().unwrap();

    // Assert
    assert!(replay.peak_accounted_bytes <= 4 * MIB);
    assert_eq!(runtime.total_memtable_bytes, 0);
    assert!(runtime.manifest_flush_frontiers.get(&0).unwrap().unwrap() >= through);
    drop(metrics);
    recovered.shutdown(TIMEOUT)?;
    let mut reopened = Engine::open(cloud.options(path).build()?)?;
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    for index in 0..12_u8 {
        assert_eq!(
            read.get(&[index])?.as_deref(),
            Some(vec![index; 160 * 1024].as_slice())
        );
    }
    drop(read);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_leave_a_foreign_simulator_untouched_when_probing_an_existing_directory() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let cloud = directory.path().join("cloud_store");
    fs::create_dir(&cloud)?;
    fs::write(cloud.join("NAMESPACE"), b"foreign")?;

    // Act
    let refused = Engine::open(options(directory.path())?);

    // Assert
    assert!(refused.is_err());
    assert_eq!(fs::read_dir(directory.path())?.count(), 1);
    assert_eq!(fs::read_dir(&cloud)?.count(), 1);
    assert_eq!(fs::read(cloud.join("NAMESPACE"))?, b"foreign");
    Ok(())
}

#[test]
fn should_reject_a_replaced_simulated_table_when_the_length_is_unchanged() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let opts = options(directory.path())?;
    let mut engine = Engine::open(opts.clone())?;
    let family = engine.get_column_family("default").unwrap();
    commit(&engine, 0)?;
    engine.flush_cf(&family)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = Engine::open(opts.clone())?;
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    reopened.shutdown(TIMEOUT)?;
    let table = fs::read_dir(directory.path().join("cloud_store/sst"))?
        .next()
        .expect("one selected SST")?
        .path();
    let mut bytes = fs::read(&table)?;
    bytes[0] ^= 1;
    let replacement = directory.path().join("replacement");
    fs::write(&replacement, &bytes)?;

    // Act
    fs::rename(&replacement, &table)?;
    let refused = Engine::open(opts);

    // Assert
    assert!(matches!(refused, Err(MidgeError::Corruption(_))));
    assert_eq!(fs::read(&table)?, bytes);
    Ok(())
}

#[test]
fn should_checkpoint_the_shared_tail_when_recovery_has_its_own_allowance() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut cloud = CloudRestart::new();
    let writer = Engine::open(cloud.options(path).build()?)?;
    let through = commit(&writer, 0)?;
    cloud.crash(writer);
    let shared = SharedMemoryBudget::new(128 * MIB);
    let opts = cloud
        .options(path)
        .memory_budget(MemoryBudget::Bytes(32 * MIB))
        .cloud_wal_recovery_memory_budget(64 * MIB)
        .shared_memory_budget(shared.clone())
        .build()?;

    // Act
    let mut recovered = Engine::open(opts)?;
    let metrics = recovered.metrics();
    let startup = metrics.get_runtime_metrics().unwrap();
    let accounting = metrics.cloud_wal_recovery_memory().unwrap();

    // Assert
    assert_eq!(accounting.allowance_bytes, 64 * MIB);
    assert!(accounting.peak_accounted_bytes > 0);
    assert!(accounting.peak_accounted_bytes <= accounting.allowance_bytes);
    assert_eq!(startup.memory_budget.unwrap().limit_bytes, 32 * MIB);
    assert_eq!(startup.total_memtable_bytes, 0);
    assert!(startup.manifest_flush_frontiers.get(&0).unwrap().unwrap() >= through);
    drop(metrics);
    recovered.shutdown(TIMEOUT)?;
    drop(recovered);
    assert_eq!(shared.used_bytes(), 0);
    let mut fresh = Engine::open(cloud.options(path).build()?)?;
    let read = fresh.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    fresh.shutdown(TIMEOUT)
}

/// Holds a prepared runtime until its timed caller has given up.
#[derive(Debug)]
struct OutlastCaller(std::time::Duration);

impl crate::runtime::StartupObserver for OutlastCaller {
    fn observe(&self, event: crate::runtime::StartupEvent) {
        if event == crate::runtime::StartupEvent::RuntimePrepared {
            std::thread::sleep(self.0);
        }
    }
}

#[test]
fn should_reopen_without_waiting_for_the_lease_when_a_prepared_open_times_out() -> MidgeResult<()> {
    // Arrange: the simulated clock stands still, so no lease can expire.
    let restart = CloudRestart::new();
    let directory = tempfile::tempdir()?;
    let budget = std::time::Duration::from_secs(1);
    let options = restart
        .options(directory.path())
        .open_timeout(budget)
        .startup_observer_for_testing(Arc::new(OutlastCaller(2 * budget)))
        .build()?;

    // Act: the abandoned startup worker cleans up after its caller returns.
    let timed_out = Engine::open(options);
    let limit = std::time::Instant::now() + 10 * budget;
    let reopened = loop {
        let result = Engine::open(restart.options(directory.path()).build()?);
        if result.is_ok() || std::time::Instant::now() > limit {
            break result;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };

    // Assert
    assert!(matches!(timed_out, Err(MidgeError::Timeout(_))));
    reopened?.shutdown(10 * budget)
}
