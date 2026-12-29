use super::*;
use crate::engine::StorageVerifier;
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
    assert_eq!(report.wal_recovery_records_replayed, 3);
    assert_eq!(report.wal_recovery_bytes_replayed, 5 + 6 + 7 + 3 * 4);
    assert!(private > shared && buffered > private && later > buffered);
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
        let mut provider = fixture.state.lock().unwrap();
        let (_, (body, _)) = provider
            .objects
            .iter_mut()
            .find(|(key, _)| key.ends_with(".sst"))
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
