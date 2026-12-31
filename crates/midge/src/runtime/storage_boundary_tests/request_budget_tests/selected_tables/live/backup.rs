use super::*;
use crate::engine::VerificationBarrierGuard;
use cntryl_midge_durability::selection::remote::CloudBackupCut;

fn empty_store(fixture: &Fixture) -> ControlStore {
    control(Arc::new(CloudStorage::new(fixture.backend(), "db".into()))).0
}

fn capture(handle: &RuntimeHandle) -> MidgeResult<CloudBackupCut> {
    let mut barrier = VerificationBarrierGuard::acquire_for_backup(handle, TIMEOUT)?;
    let Some(crate::engine::CapturedSelection::Cloud(cut)) = barrier.take_backup() else {
        panic!("expected a cloud backup cut");
    };
    assert_eq!(barrier.sequence(), cut.through());
    barrier.release()?;
    Ok(*cut)
}

#[test]
fn should_select_the_private_suffix_when_capturing_an_active_cloud_backup() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let archive = Fixture::new(Dialect::GcsXml);
    let restored = Fixture::new(Dialect::GcsXml);
    let backup = empty_store(&archive);
    let target = empty_store(&restored);
    let first = put(&handle, b"private", DurabilityPolicy::Strict)?;

    // Act
    let cut = capture(&handle)?;
    let selected = store.read(&OperationDeadline::from_budget(TIMEOUT))?;
    let before = shared_rows(&store)?;
    let later = strict(&handle, b"newer")?;
    let after = shared_rows(&store)?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let pinned = memory.foreground.used();
    assert_eq!(cut.through(), first);
    assert_eq!(cut.root(), &selected);
    let copied = cut.copy_to(&backup, [10; 16], &deadline)?;
    let released = memory.foreground.used();
    let rebound = backup.restore(&target, [11; 16], &memory.foreground, &deadline)?;
    let recovered = target.recover_memtables(None, &deadline, memory.recovery_memtables())?;

    // Assert
    assert_eq!(before, [(b"private".to_vec(), first)]);
    assert_eq!(
        after,
        [(b"private".to_vec(), first), (b"newer".to_vec(), later)]
    );
    assert_eq!(shared_rows(&target)?, before);
    assert_eq!(recovered.through, first);
    assert_eq!(copied.predecessor, selected.identity()?);
    assert_eq!(rebound.predecessor, copied.identity()?);
    assert!(pinned > released);
    Ok(())
}

#[test]
fn should_include_unlogged_rows_only_when_their_cloud_table_is_selected() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let archive = Fixture::new(Dialect::GcsXml);
    let restored = Fixture::new(Dialect::GcsXml);
    let backup = empty_store(&archive);
    let target = empty_store(&restored);
    let family = families::create(&handle)?;
    let unlogged = put_family(&handle, family, b"table", DurabilityPolicy::BestEffort)?;

    // Act
    let refused = capture(&handle);
    flush::flush(&handle, family)?;
    let cut = capture(&handle)?;
    let selected = store.read(&OperationDeadline::from_budget(TIMEOUT))?;
    let through = cut.through();
    assert_eq!(cut.root(), &selected);
    // Drop the only live reference to the table, then let shutdown run
    // reclamation. The captured backup must pin the earlier catalog and SST.
    families::retire(&handle, family, false)?;
    assert!(handle.snapshot_cache.load_family(family).is_none());
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    cut.copy_to(&backup, [10; 16], &deadline)?;
    backup.restore(&target, [11; 16], &memory.foreground, &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let (writer, cache, replay) =
        target.start_fresh_cache(fs.clone(), [12; 16], memory.recovery_memtables(), &deadline)?;
    let restored_family = writer.catalog().family_id("orders");
    let frontier = writer.catalog().family_frontier(family)?;
    let (_reopened, handle) = start(CloudStartup {
        db_path: restored.directory.path(),
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
    let (visible, snapshot) = handle.snapshot_cache.load_family(family).unwrap();

    // Assert
    assert!(matches!(refused, Err(MidgeError::WriteStall(_))));
    assert_eq!(shared_rows(&target)?.len(), 0);
    assert_eq!(restored_family, Some(family));
    assert_eq!(through, unlogged);
    assert_eq!(frontier, unlogged);
    assert_eq!(visible, unlogged);
    assert_eq!(snapshot.get(b"table", visible)?, Some(b"live".to_vec()));
    handle.shutdown(TIMEOUT)
}

#[test]
fn should_exclude_unused_reservations_when_capturing_after_cloud_restart() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let applied = strict(&handle, b"before")?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let startup = flush::restart_tables(&fixture, &device, &store, &memory)?;
    let (_runtime, handle) = start(startup)?;

    // Act
    let cut = capture(&handle)?;
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(cut.root().sequence_limit > applied);
    assert_eq!(cut.through(), applied);
    verify_released_rows(&fixture, &store, &[(b"before".to_vec(), applied)])
}

#[test]
fn should_leave_the_archive_empty_when_the_captured_root_generation_changes() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, _runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let archive = Fixture::new(Dialect::GcsXml);
    let backup = empty_store(&archive);
    let first = strict(&handle, b"first")?;
    let cut = capture(&handle)?;
    let key = format!("roots/{}", hex::encode(cut.root().identity()?));
    let later = strict(&handle, b"later")?;
    handle.shutdown(TIMEOUT)?;

    // Act
    // Preserve the captured bytes, including the digest. Only the pinned
    // provider generation differs. The newer live selection is still sound.
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .get_mut(&fixture.dialect.path(&key))
        .unwrap()
        .1 += 1;
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let result = cut.copy_to(&backup, [10; 16], &deadline);

    // Assert
    result.expect_err("replacement generation must not be copied");
    assert_eq!(archive.state.lock().unwrap().objects.len(), 0);
    verify_released_rows(
        &fixture,
        &store,
        &[(b"first".to_vec(), first), (b"later".to_vec(), later)],
    )
}
