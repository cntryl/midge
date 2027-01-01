use super::*;

fn cloud_disk(engine: &Engine) -> cntryl_midge_storage::LocalStorageBudget {
    use crate::runtime::transaction_spill::SpillDiskBudget;

    // Scratch and WAL admission must use the same private disk budget.
    let (_, disk) = engine.transaction_memory_pool.ordered_scratch_budgets(0);
    let SpillDiskBudget::Selected(storage) = disk else {
        panic!("missing selected cloud disk budget");
    };
    storage
}

#[test]
fn should_release_write_waiters_when_the_only_reclaimable_flush_becomes_retained() -> MidgeResult<()>
{
    // Arrange: only the live flush could free enough space for the larger admission.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "write-capacity", "retained-flush")
            .local_storage_budget(512 * 1024)
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let storage = cloud_disk(&engine);
    let mut flush = storage
        .reserve_flush_staging(128 * 1024)
        .expect("live flush reservation");
    let scratch_bytes = storage
        .budget_snapshot()
        .free_bytes
        .checked_sub(64 * 1024)
        .expect("room for the smaller write");
    storage.admit_local_scratch_bytes(scratch_bytes)?;
    let before = engine.metrics().get_runtime_metrics()?;
    let charged = storage.budget_snapshot().total_committed_bytes;
    assert!(matches!(
        storage.admit_write_wal(96 * 1024, || 0),
        Err(MidgeError::WriteStall(_))
    ));
    assert!(!engine.wait_for_write_stall_clear(0, Duration::from_millis(25))?);

    // Act: the failed unlink keeps its charge without a remaining producer of free space.
    flush.retain();
    drop(flush);
    let cleared = engine.wait_for_write_stall_clear(0, Duration::from_secs(2))?;
    let retry = storage.admit_write_wal(96 * 1024, || 0);

    // Assert: the wait ends before any write retries or releases the retained bytes.
    assert!(cleared, "the obsolete capacity wait remained registered");
    assert!(matches!(retry, Err(MidgeError::NoSpace(_))));
    assert_eq!(storage.budget_snapshot().total_committed_bytes, charged);
    let after = engine.metrics().get_runtime_metrics()?;
    assert_eq!(after.current_sequence, before.current_sequence);
    assert_eq!(after.wal_append_count, before.wal_append_count);

    let mut writer = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    writer.put(b"fit".to_vec(), b"writable".to_vec(), None)?;
    writer.commit(WriteOptions::strict())?;
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"fit")?.as_deref(), Some(b"writable".as_slice()));
    Ok(())
}

#[test]
fn should_stall_a_write_when_running_compaction_holds_the_needed_capacity() -> MidgeResult<()> {
    // Arrange: the same write fits as soon as the compaction returns its staging.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "write-capacity", "compaction-held")
            .local_storage_budget(512 * 1024)
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let storage = cloud_disk(&engine);
    let free = storage.budget_snapshot().free_bytes;
    let mut staging = storage.reserve_compaction_staging(0)?;
    staging.grow(free - 32 * 1024)?;
    let write = || {
        let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        transaction.put(b"key".to_vec(), vec![7; 32 * 1024], None)?;
        transaction.commit(WriteOptions::strict())
    };

    // Act
    let during = write();
    drop(staging);
    let after = write();

    // Assert
    assert!(after.is_ok(), "write after the compaction: {after:?}");
    assert!(
        matches!(during, Err(MidgeError::WriteStall(_))),
        "write during the compaction: {during:?}"
    );
    Ok(())
}

const LARGE_VALUE_BYTES: usize = 4 * 1024 * 1024;

/// Options whose replay limit admits the large transactions below.
fn upload_memory_options(directory: &tempfile::TempDir, prefix: &str) -> OpenOptionsBuilder {
    OpenOptions::cloud_simulated(directory.path(), "write-capacity", prefix)
        .memory_budget(MemoryBudget::Bytes(2 * 1024 * 1024 * 1024))
        .background_compaction_for_testing(false)
}

/// `len` bytes that no codec makes smaller.
fn incompressible(state: &mut u64, len: usize) -> Vec<u8> {
    std::iter::repeat_with(|| {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        state.to_le_bytes()
    })
    .take(len / 8)
    .flatten()
    .collect()
}

/// One transaction of `mib` MiB of incompressible values.
fn commit_large(engine: &Engine, mib: usize, options: WriteOptions) -> MidgeResult<()> {
    let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for index in 0..mib * 1024 * 1024 / LARGE_VALUE_BYTES {
        transaction.put(
            format!("large-{index}").into_bytes(),
            incompressible(&mut state, LARGE_VALUE_BYTES),
            None,
        )?;
    }
    transaction.commit(options)?;
    Ok(())
}

fn commit_small(engine: &Engine) -> MidgeResult<()> {
    let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    transaction.put(b"small".to_vec(), b"value".to_vec(), None)?;
    transaction.commit(WriteOptions::strict())?;
    Ok(())
}

fn commit_cloud_strict_of(mib: usize) -> (MidgeResult<()>, MidgeResult<()>) {
    let _scope = cntryl_midge_core::failpoints::GateScope::enter();
    let directory = tempfile::tempdir().expect("directory");
    let engine = Engine::open(
        upload_memory_options(&directory, "large-segment")
            .build()
            .expect("options"),
    )
    .expect("engine");
    let large = commit_large(&engine, mib, WriteOptions::strict());
    let small = commit_small(&engine);
    (large, small)
}

#[test]
fn should_confirm_strict_cloud_commit_when_segment_needs_less_than_upload_memory() {
    // Arrange
    let mib = 32;

    // Act
    let (large, small) = commit_cloud_strict_of(mib);

    // Assert
    assert!(large.is_ok(), "large commit: {large:?}");
    assert!(small.is_ok(), "small commit: {small:?}");
}

#[test]
fn should_confirm_strict_cloud_commits_when_accepted_segment_exceeds_upload_memory() {
    // Arrange: the store is healthy and the commit is below the replay limit.
    let mib = 40;

    // Act
    let (large, small) = commit_cloud_strict_of(mib);

    // Assert
    assert!(
        large.is_ok() && small.is_ok(),
        "large commit: {large:?}; later small commit: {small:?}"
    );
}

/// A database that an earlier version left with an oversized sealed segment
/// must catch up after an update, without the caller changing its options.
#[cfg(feature = "failpoints")]
#[test]
fn should_upload_oversized_segment_when_database_reopens_with_its_upload_owed() -> MidgeResult<()> {
    // Arrange: no upload succeeds, so the sealed segment stays local.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    fail::cfg("midge::cloud::inject_fail_wal_upload", "return").expect("failing uploads");
    let directory = tempfile::tempdir()?;
    let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
    let options = || {
        upload_memory_options(&directory, "owed-segment")
            .lease_clock_for_testing(Arc::new(clock.clone()))
    };
    let mut engine = Engine::open(
        options()
            .shutdown_cloud_drain_timeout_for_testing(Duration::from_millis(100))
            .build()?,
    )?;
    commit_large(&engine, 40, WriteOptions::buffered())?;
    let stopped = engine.shutdown(Duration::from_secs(60));
    drop(engine);
    fail::remove("midge::cloud::inject_fail_wal_upload");
    // The failed drain leaves the old grant live until expiry.
    clock.advance(Duration::from_hours(1));

    // Act: a new write is refused with a stall until the owed segment is queued.
    let reopened = Engine::open(options().build()?)?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let strict = loop {
        match commit_small(&reopened) {
            Err(MidgeError::WriteStall(_)) if std::time::Instant::now() < deadline => {
                reopened.wait_for_write_stall_clear(0, Duration::from_secs(1))?;
            }
            result => break result,
        }
    };

    // Assert: a confirmed later commit proves that the segment before it is
    // published too.
    assert!(stopped.is_err(), "the segment was not owed: {stopped:?}");
    assert!(strict.is_ok(), "strict commit: {strict:?}");
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    let last = read.get(b"large-9")?.expect("last large value");
    assert_eq!(last.len(), LARGE_VALUE_BYTES);
    Ok(())
}

/// `earlier` cloud-async segments are uploading to a healthy store that takes
/// two seconds for each; then a cloud-strict commit fills one more segment. The
/// disk is slow too, so sealing a segment takes a while.
#[cfg(feature = "failpoints")]
fn commit_strict_behind_slow_uploads(earlier: usize) -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    fail::cfg("midge::cloud::before_wal_upload", "sleep(2000)").expect("slow uploads");
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(upload_memory_options(&directory, "busy-uploads").build()?)?;
    // Each commit finds the segment of the one before it still being sealed.
    fail::cfg("midge::wal::before_physical_sync", "sleep(300)").expect("slow seals");
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut result = Ok(());
    for index in 0..=earlier {
        let options = if index < earlier {
            WriteOptions::buffered()
        } else {
            WriteOptions::strict()
        };
        let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        transaction.put(
            format!("segment-{index}").into_bytes(),
            incompressible(&mut state, 17 * 1024 * 1024),
            None,
        )?;
        result = transaction.commit(options).map(drop);
    }
    result
}

#[cfg(feature = "failpoints")]
#[test]
fn should_confirm_strict_cloud_commit_when_slow_uploads_fit_upload_memory() {
    // Arrange
    let earlier_uploads = 1;

    // Act
    let result = commit_strict_behind_slow_uploads(earlier_uploads);

    // Assert
    assert!(result.is_ok(), "strict commit: {result:?}");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_confirm_strict_cloud_commit_when_slow_uploads_hold_the_upload_memory() {
    // Arrange: the third upload only has to wait for the first two.
    let earlier_uploads = 2;

    // Act
    let result = commit_strict_behind_slow_uploads(earlier_uploads);

    // Assert
    assert!(result.is_ok(), "strict commit: {result:?}");
}
