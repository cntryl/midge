use super::*;
use crate::{MemoryBudget, SharedMemoryBudget};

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
fn should_recover_every_accepted_large_key_when_cloud_strict_crashes_before_flush(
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
    let committed = txn.commit_with_sequence(WriteOptions::cloud_strict());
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
    let sequence = txn.commit_with_sequence(WriteOptions::cloud_strict())?;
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
    let result = txn.commit(WriteOptions::cloud_strict());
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
    txn.commit(WriteOptions::cloud_strict())?;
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
        through = txn.commit_with_sequence(WriteOptions::cloud_strict())?;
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
