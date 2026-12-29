use super::*;
use crate::engine::VerificationBarrierGuard;

fn active(fixture: &Fixture) -> MidgeResult<(Runtime, RuntimeHandle, ControlStore)> {
    let (store, genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let path = fixture.directory.path();
    let memory = EngineMemory::new(&crate::OpenOptions::local(path).build()?);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let cache = writer.start_cache(fs.clone(), [4; 16])?;
    let replay = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    let (runtime, handle) = start(CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
    Ok((runtime, handle, store))
}

#[test]
fn should_select_the_private_suffix_when_capturing_an_active_cloud_backup() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (_runtime, handle, store) = active(&fixture)?;
    let first = put(&handle, b"private", DurabilityPolicy::Strict)?;

    // Act
    let captured =
        VerificationBarrierGuard::acquire_for_backup(&handle, TIMEOUT).and_then(|mut barrier| {
            let sequence = barrier.sequence();
            barrier.release()?;
            Ok(sequence)
        });
    let remote = shared_rows(&store)?;
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert_eq!(captured?, first);
    assert_eq!(remote, [(b"private".to_vec(), first)]);
    Ok(())
}
