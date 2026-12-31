use super::*;
use cntryl_midge_core::simulation::clock::SimulatedClock;

pub(super) fn flush(handle: &RuntimeHandle, cf_id: u32) -> MidgeResult<()> {
    let message = RuntimeMsg::FlushMemtable {
        request_id: next_request_id()?,
        cf_id,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    };
    match handle.send_and_wait_timeout(message, TIMEOUT)? {
        Some(RuntimeResponse::Ok { .. }) => Ok(()),
        Some(RuntimeResponse::Error { error, .. }) => Err(error),
        response => panic!("unexpected selected flush response {response:?}"),
    }
}

pub(super) fn start_tables(
    fixture: &Fixture,
    device: &CrashDevice,
    memory: &EngineMemory,
) -> MidgeResult<(ControlStore, Runtime, RuntimeHandle)> {
    let (store, startup) = table_startup(fixture, device, memory)?;
    let (runtime, handle) = start(startup)?;
    Ok((store, runtime, handle))
}

pub(super) fn table_startup<'a>(
    fixture: &'a Fixture,
    device: &CrashDevice,
    memory: &'a EngineMemory,
) -> MidgeResult<(ControlStore, CloudStartup<'a>)> {
    startup_with_clock(fixture, device, memory, SimulatedClock::new())
}

pub(super) fn startup_with_clock<'a>(
    fixture: &'a Fixture,
    device: &CrashDevice,
    memory: &'a EngineMemory,
    clock: SimulatedClock,
) -> MidgeResult<(ControlStore, CloudStartup<'a>)> {
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = super::super::control_with_clock(cloud, clock);
    startup_with_store(fixture, device, memory, store, genesis)
}

fn startup_with_store<'a>(
    fixture: &'a Fixture,
    device: &CrashDevice,
    memory: &'a EngineMemory,
    store: ControlStore,
    genesis: super::super::Genesis,
) -> MidgeResult<(ControlStore, CloudStartup<'a>)> {
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let path = fixture.directory.path();
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let cache = writer.start_cache(fs.clone(), [4; 16])?;
    let replay = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    let startup = CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory,
        timeout: TIMEOUT,
        deadline,
    };
    Ok((store, startup))
}

pub(super) fn restart_tables<'a>(
    fixture: &'a Fixture,
    device: &CrashDevice,
    store: &ControlStore,
    memory: &'a EngineMemory,
) -> MidgeResult<CloudStartup<'a>> {
    device.power_loss_with(|_| 0);
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let (writer, cache, replay) =
        store.resume_cache(fs.clone(), [5; 16], memory.recovery_memtables(), &deadline)?;
    Ok(CloudStartup {
        db_path: fixture.directory.path(),
        fs,
        writer,
        cache,
        replay,
        memory,
        timeout: TIMEOUT,
        deadline,
    })
}

#[test]
fn should_reopen_all_checkpointed_rows_when_cloud_roles_are_split() -> MidgeResult<()> {
    // Arrange
    let meta = Fixture::new(Dialect::GcsXml);
    let wal = Fixture::new(Dialect::GcsXml);
    let tables = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(meta.directory.path()).build()?);
    let store = super::super::split::store(&meta, &wal, &tables)?;
    let (store, startup) =
        startup_with_store(&meta, &device, &memory, store, super::super::genesis())?;
    let (runtime, handle) = start(startup)?;
    for key in [b"row1", b"row2"] {
        strict(&handle, key)?;
        flush(&handle, 0)?;
    }

    // Act
    let result = handle.send_and_wait_timeout(
        RuntimeMsg::CompactAll {
            request_id: next_request_id()?,
        },
        TIMEOUT,
    )?;
    assert!(
        matches!(result, Some(RuntimeResponse::Ok { .. })),
        "{result:?}"
    );
    let through = put(&handle, b"row3", DurabilityPolicy::BestEffort)?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let startup = restart_tables(&meta, &device, &store, &memory)?;
    let installed: Vec<_> = startup
        .writer
        .catalog()
        .tables()
        .map(|(level, table)| (level, table.id().remote_key()))
        .collect();
    let (_runtime, handle) = start(startup)?;
    let (cut, view) = handle.snapshot_cache.load_family(0).unwrap();

    // Assert
    assert_eq!(cut, through);
    for key in [b"row1", b"row2", b"row3"] {
        assert_eq!(view.get(key, cut)?, Some(b"live".to_vec()));
    }
    assert!(installed.iter().any(|(level, _)| *level > 0));
    assert!(installed.iter().any(|(level, _)| *level == 0));
    for (_, key) in installed {
        let path = meta.dialect.path(&key);
        assert!(
            tables.state.lock().unwrap().objects.contains_key(&path),
            "{key}"
        );
        assert!(!meta.state.lock().unwrap().objects.contains_key(&path));
        assert!(!wal.state.lock().unwrap().objects.contains_key(&path));
    }
    handle.shutdown(TIMEOUT)
}

#[test]
fn should_refuse_admission_when_the_selected_lease_expires_after_preparation() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let clock = SimulatedClock::new();
    let (_store, startup) = startup_with_clock(&fixture, &device, &memory, clock.clone())?;
    let state = RuntimeState::try_from(startup)?;
    let config = RuntimeConfig {
        writer_epoch: state.writer_epoch,
        wal_durability_policy: DurabilityPolicy::CloudAsync,
        ..RuntimeConfig::default()
    };
    let scope =
        cntryl_midge_core::common::DeadlineScope::new(OperationDeadline::from_budget(TIMEOUT));
    let (_runtime, handle, admission) =
        Runtime::new().0.prepare_with_config(state, config, scope)?;

    // Act
    clock.advance(std::time::Duration::from_secs(65));
    let result = admission.accept();
    admission.cancel();

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert!(handle.acquire_transaction_guard().is_err());
    Ok(())
}

#[test]
fn should_withhold_a_selected_table_hit_when_the_cloud_lease_expires_during_read() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let clock = SimulatedClock::new();
    let (_store, startup) = startup_with_clock(&fixture, &device, &memory, clock.clone())?;
    let (_runtime, handle) = start(startup)?;
    let written = strict(&handle, b"pinned")?;
    flush(&handle, 0)?;
    let (cut, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    assert_eq!(cut, written);
    assert_eq!(
        handle.read_with_authority(|| snapshot.get(b"pinned", cut))?,
        Some(b"live".to_vec())
    );

    // Act
    let result = handle.read_with_authority(|| {
        let row = snapshot.get(b"pinned", cut)?;
        assert_eq!(row, Some(b"live".to_vec()));
        clock.advance(std::time::Duration::from_secs(65));
        Ok(row)
    });
    let admitted = handle.acquire_transaction_guard();

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert!(matches!(admitted, Err(MidgeError::Fenced(_))));
    Ok(())
}

#[test]
fn should_checkpoint_unlogged_rows_when_releasing_a_selected_cloud_cache() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = start_tables(&fixture, &device, &memory)?;
    let unlogged = put(&handle, b"unlogged", DurabilityPolicy::BestEffort)?;
    let logged = put(&handle, b"logged", DurabilityPolicy::Strict)?;

    // Act
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let startup = restart_tables(&fixture, &device, &store, &memory)?;
    let through = startup.writer.catalog().family_frontier(0)?;
    let (_runtime, handle) = start(startup)?;
    let (cut, current) = handle.snapshot_cache.load_family(0).unwrap();

    // Assert
    assert!(logged > unlogged);
    assert_eq!(through, logged);
    assert_eq!(cut, logged);
    assert_eq!(current.get(b"unlogged", cut)?, Some(b"live".to_vec()));
    assert_eq!(current.get(b"logged", cut)?, Some(b"live".to_vec()));
    handle.shutdown(TIMEOUT)
}

#[test]
fn should_keep_the_pinned_cloud_inputs_when_reopening_compacted_tables() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = start_tables(&fixture, &device, &memory)?;
    let first = put(&handle, b"alpha", DurabilityPolicy::Strict)?;
    flush(&handle, 0)?;
    let (cut, pinned) = handle.snapshot_cache.load_family(0).unwrap();
    // Overlap the first run so the job must create a replacement while
    // snapshots keep both original remote object generations pinned.
    put(&handle, b"alpha", DurabilityPolicy::Strict)?;
    let second = put(&handle, b"beta", DurabilityPolicy::Strict)?;
    flush(&handle, 0)?;
    let (before, inputs) = handle.snapshot_cache.load_family(0).unwrap();

    // Act
    let response = handle.send_and_wait_timeout(
        RuntimeMsg::CompactAll {
            request_id: next_request_id()?,
        },
        TIMEOUT,
    )?;
    assert!(
        matches!(response, Some(RuntimeResponse::Ok { .. })),
        "{response:?}"
    );
    let (_, installed) = handle.snapshot_cache.load_family(0).unwrap();
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    let startup = restart_tables(&fixture, &device, &store, &memory)?;
    let frontier = startup.writer.catalog().family_frontier(0)?;
    let levels: Vec<_> = startup
        .writer
        .catalog()
        .tables()
        .map(|(level, _)| level)
        .collect();
    let (reopened, handle) = start(startup)?;
    let (_, current) = handle.snapshot_cache.load_family(0).unwrap();

    // Assert
    assert_eq!(frontier, second);
    assert_eq!(levels.len(), 1, "{levels:?}");
    assert!(!levels.contains(&0), "{levels:?}");
    let originals = inputs.sst_view.pinned_sst_names();
    let replacements = installed.sst_view.pinned_sst_names();
    assert_eq!(originals.len(), 2);
    assert_eq!(replacements.len(), 1);
    assert!(originals.is_disjoint(&replacements));
    assert_eq!(current.sst_view.pinned_sst_names(), replacements);
    assert_eq!(cut, first);
    assert_eq!(before, second);
    // A snapshot pairs the read cut with sources that include a shared
    // active memtable. Only the captured sequence defines visibility.
    assert_eq!(pinned.get(b"alpha", cut)?, Some(b"live".to_vec()));
    assert_eq!(pinned.get(b"beta", cut)?, None);
    for view in [inputs, installed, current] {
        assert_eq!(view.get(b"alpha", second)?, Some(b"live".to_vec()));
        assert_eq!(view.get(b"beta", second)?, Some(b"live".to_vec()));
    }
    handle.shutdown(TIMEOUT)?;
    drop(reopened);
    Ok(())
}

#[test]
fn should_reopen_the_selected_cloud_table_when_a_flush_precedes_later_wal_rows() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let clock = SimulatedClock::new();
    let (store, startup) = startup_with_clock(&fixture, &device, &memory, clock.clone())?;
    let (runtime, handle) = start(startup)?;
    let first = put(&handle, b"table", DurabilityPolicy::Strict)?;
    let (_, pinned) = handle.snapshot_cache.load_family(0).unwrap();

    // Act
    flush(&handle, 0)?;
    let (_, installed) = handle.snapshot_cache.load_family(0).unwrap();
    let later = strict(&handle, b"tail")?;
    // End this lease before shutdown can checkpoint the tail as well.
    clock.advance(std::time::Duration::from_secs(120));
    let _ = handle.shutdown(TIMEOUT);
    drop((runtime, handle));
    let startup = restart_tables(&fixture, &device, &store, &memory)?;
    let frontier = startup.writer.catalog().family_frontier(0)?;
    let tables = startup.writer.catalog().tables().count();
    let (reopened, handle) = start(startup)?;
    let (_, current) = handle.snapshot_cache.load_family(0).unwrap();

    // Assert
    assert_eq!(frontier, first);
    assert_eq!(tables, 1);
    assert!(later > first);
    assert_eq!(pinned.get(b"table", first)?, Some(b"live".to_vec()));
    assert_eq!(installed.get(b"table", first)?, Some(b"live".to_vec()));
    assert_eq!(current.get(b"table", later)?, Some(b"live".to_vec()));
    assert_eq!(current.get(b"tail", later)?, Some(b"live".to_vec()));
    handle.shutdown(TIMEOUT)?;
    drop(reopened);
    Ok(())
}
