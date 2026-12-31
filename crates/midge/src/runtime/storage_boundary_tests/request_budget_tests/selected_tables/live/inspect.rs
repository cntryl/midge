use super::*;
use crate::engine::StorageVerifier;
use cntryl_midge_core::cloud_layout::CloudObjectLayout;
use cntryl_midge_durability::selection::local;

fn online(
    fixture: &Fixture,
    device: &CrashDevice,
) -> MidgeResult<(ControlStore, Runtime, RuntimeHandle, StorageVerifier)> {
    let path = fixture.directory.path();
    let memory = EngineMemory::new(&crate::OpenOptions::local(path).build()?);
    let (store, startup) = flush::table_startup(fixture, device, &memory)?;
    let fs = startup.fs.clone();
    let state = RuntimeState::try_from(startup)?;
    let mut config = RuntimeConfig {
        writer_epoch: state.writer_epoch,
        wal_durability_policy: DurabilityPolicy::CloudAsync,
        ..RuntimeConfig::default()
    };
    // Only explicit seals should advance the provider during this inspection.
    config.cloud_runtime_policy.wal_seal.max_flush_delay = TIMEOUT;
    let (runtime, handle) = Runtime::new().0.start_with_config(state, config)?;
    let verifier = StorageVerifier::new(handle.clone(), fs, path.to_owned(), false, true);
    Ok((store, runtime, handle, verifier))
}

#[test]
fn should_count_each_selected_row_once_when_inspecting_a_buffered_cloud_writer() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let (store, _runtime, handle, verifier) = online(&fixture, &device)?;
    put(&handle, b"table", DurabilityPolicy::Strict)?;
    flush::flush(&handle, 0)?;
    let shared = strict(&handle, b"shared")?;
    let private = put(&handle, b"private", DurabilityPolicy::Strict)?;
    let buffered = put(&handle, b"buffered", DurabilityPolicy::Batched)?;
    let unlogged = put(&handle, b"unlogged", DurabilityPolicy::BestEffort)?;
    let root = store.read(&OperationDeadline::from_budget(TIMEOUT))?;
    let files = device.files();
    let objects = fixture.state.lock().unwrap().objects.clone();

    // Act
    let result = verifier.verify_storage(TIMEOUT);
    let inspected_files = device.files();
    let inspected_objects = fixture.state.lock().unwrap().objects.clone();
    let later = strict(&handle, b"later")?;
    handle.shutdown(TIMEOUT)?;

    // Assert
    let report = result?;
    assert_eq!(files, inspected_files);
    assert_eq!(objects, inspected_objects);
    assert!(!report.authoritative);
    assert_eq!(report.manifest_epoch, root.generation);
    assert_eq!(report.manifest_files_verified, 1);
    assert_eq!(report.sst_files_verified, 1);
    assert_eq!(report.data_blocks_verified, 1);
    assert_eq!(report.wal_boundary, Some(private));
    // The first row is now reachable only through the selected table.
    // Count each remaining WAL row once, even across the shared overlap.
    assert_eq!(report.wal_recovery_records_replayed, 2);
    assert_eq!(report.wal_recovery_bytes_replayed, 6 + 7 + 2 * 4);
    assert!(private > shared && buffered > private && unlogged > buffered && later > unlogged);
    Ok(())
}

#[test]
fn should_reject_corrupt_table_bytes_when_the_cloud_generation_has_not_changed() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let (_store, _runtime, handle, verifier) = online(&fixture, &device)?;
    put(&handle, b"table", DurabilityPolicy::Strict)?;
    flush::flush(&handle, 0)?;
    let damaged = {
        let tables = fixture.dialect.path(CloudObjectLayout::SST_PREFIX);
        let mut provider = fixture.state.lock().unwrap();
        let (_, (body, _)) = provider
            .objects
            .iter_mut()
            .find(|(key, _)| key.starts_with(&tables))
            .unwrap();
        body[0] ^= 1;
        provider.objects.clone()
    };

    // Act
    let result = verifier.verify_storage(TIMEOUT);
    let after = fixture.state.lock().unwrap().objects.clone();
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert_eq!(after, damaged);
    Ok(())
}

#[test]
fn should_refuse_a_damaged_selected_cache_suffix_when_shared_history_is_valid() -> MidgeResult<()> {
    use cntryl_midge_core::io::{OpenMode, OpenOptions};

    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let (store, _runtime, handle, verifier) = online(&fixture, &device)?;
    let shared = strict(&handle, b"shared")?;
    put(&handle, b"private", DurabilityPolicy::Strict)?;
    let database = store
        .read(&OperationDeadline::from_budget(TIMEOUT))?
        .database;
    let fs = device.fs();
    let active = local::read(&fs, database)?.active.unwrap();
    let path = local::segment_path(active.segment);
    let mut file = fs
        .open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                ..OpenOptions::READ_ONLY
            },
        )
        .unwrap();
    let offset = active.end - 1;
    let saved = file.read_at(offset, 1).unwrap();
    file.write_at(offset, vec![saved[0] ^ 1].into()).unwrap();
    let damaged = device.files();

    // Act
    let result = verifier.verify_storage(TIMEOUT);
    let after = device.files();
    let remote = shared_rows(&store)?;
    file.write_at(offset, saved).unwrap();
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert_eq!(after, damaged);
    assert_eq!(remote, [(b"shared".to_vec(), shared)]);
    Ok(())
}

#[test]
fn should_refuse_a_foreign_cache_when_verifying_an_active_cloud_writer() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let foreign = CrashDevice::new();
    let (_store, _runtime, handle, verifier) = online(&fixture, &device)?;
    let commit = put(&handle, b"private", DurabilityPolicy::Strict)?;
    let mismatched = StorageVerifier::new(
        handle.clone(),
        Arc::new(foreign.fs()),
        fixture.directory.path().to_owned(),
        false,
        true,
    );
    let files = device.files();
    let objects = fixture.state.lock().unwrap().objects.clone();

    // Act
    let rejected = mismatched.verify_storage(TIMEOUT);
    let accepted = verifier.verify_storage(TIMEOUT);
    let after = device.files();
    let provider = fixture.state.lock().unwrap().objects.clone();
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(
        matches!(rejected, Err(MidgeError::Fenced(_))),
        "{rejected:?}"
    );
    assert_eq!(accepted?.wal_boundary, Some(commit));
    assert_eq!(foreign.files().len(), 0);
    assert_eq!(after, files);
    assert_eq!(provider, objects);
    Ok(())
}

#[test]
fn should_exclude_the_unused_grant_when_inspecting_an_idle_reopened_cache() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let path = fixture.directory.path();
    let memory = EngineMemory::new(&crate::OpenOptions::local(path).build()?);
    let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
    let (store, startup) = flush::startup_with_clock(&fixture, &device, &memory, clock.clone())?;
    let (runtime, handle) = start(startup)?;
    let commit = strict(&handle, b"logged")?;
    let grant = store
        .read(&OperationDeadline::from_budget(TIMEOUT))?
        .sequence_limit;
    // Force takeover with real WAL to inspect before a clean release
    // can move it into the table frontier.
    clock.advance(std::time::Duration::from_secs(120));
    let _ = handle.shutdown(TIMEOUT);
    drop((runtime, handle));
    let startup = flush::restart_tables(&fixture, &device, &store, &memory)?;
    let fs = startup.fs.clone();
    let selected = startup.replay.root.clone();
    let (_runtime, handle) = start(startup)?;
    let verifier = StorageVerifier::new(handle.clone(), fs, path.to_owned(), false, true);
    let files = device.files();
    fixture.state.lock().unwrap().requests.clear();

    // Act
    let result = verifier.verify_storage(TIMEOUT);
    let after = device.files();
    let requests = fixture.state.lock().unwrap().requests.clone();
    handle.shutdown(TIMEOUT)?;

    // Assert
    let report = result?;
    assert!(selected.sequence_limit > grant && grant > commit);
    assert_eq!(report.manifest_epoch, selected.generation);
    assert_eq!(report.wal_boundary, Some(commit));
    assert_eq!(report.wal_recovery_records_replayed, 1);
    assert_eq!(report.wal_recovery_bytes_replayed, 10);
    assert_eq!(after, files);
    assert!(requests
        .iter()
        .all(|(verb, _)| matches!(verb.as_str(), "HEAD" | "GET")));
    Ok(())
}
