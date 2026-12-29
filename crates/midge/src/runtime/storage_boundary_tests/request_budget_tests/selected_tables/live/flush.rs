use super::*;

fn flush(handle: &RuntimeHandle, cf_id: u32) -> MidgeResult<()> {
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

#[test]
fn should_reopen_the_selected_cloud_table_when_a_flush_precedes_later_wal_rows() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (store, genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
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
    let first = put(&handle, b"table", DurabilityPolicy::Strict)?;
    let (_, pinned) = handle.snapshot_cache.load_family(0).unwrap();

    // Act
    flush(&handle, 0)?;
    let (_, installed) = handle.snapshot_cache.load_family(0).unwrap();
    let later = put(&handle, b"tail", DurabilityPolicy::Strict)?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    device.power_loss_with(|_| 0);
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let (writer, cache, replay) =
        store.resume_cache(fs.clone(), [5; 16], memory.recovery_memtables(), &deadline)?;
    let frontier = writer.catalog().family_frontier(0)?;
    let tables = writer.catalog().tables().count();
    let (reopened, handle) = start(CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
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
