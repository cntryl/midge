use super::*;

pub(super) fn create(handle: &RuntimeHandle) -> MidgeResult<u32> {
    let msg = RuntimeMsg::ManifestCreateColumnFamily {
        request_id: next_request_id()?,
        name: "orders".into(),
    };
    match handle.send_and_wait_timeout(msg, TIMEOUT)? {
        Some(RuntimeResponse::ColumnFamilyCreated { cf_id, .. }) => Ok(cf_id),
        Some(RuntimeResponse::Error { error, .. }) => Err(error),
        response => panic!("unexpected create response {response:?}"),
    }
}

fn retire(handle: &RuntimeHandle, cf_id: u32, discard_unflushed: bool) -> MidgeResult<()> {
    let msg = RuntimeMsg::ManifestDropColumnFamily {
        request_id: next_request_id()?,
        cf_id,
        discard_unflushed,
    };
    match handle.send_and_wait_timeout(msg, TIMEOUT)? {
        Some(RuntimeResponse::Ok { .. }) => Ok(()),
        Some(RuntimeResponse::Error { error, .. }) => Err(error),
        response => panic!("unexpected drop response {response:?}"),
    }
}

#[test]
fn should_preserve_only_live_incarnations_when_restarting_after_private_family_changes(
) -> MidgeResult<()> {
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
    let first = put(&handle, b"default", DurabilityPolicy::CloudAsync)?;

    // Act
    let old = create(&handle)?;
    assert_eq!(create(&handle)?, old);
    let drained = shared_rows(&store)?;
    let previous = put_family(&handle, old, b"previous", DurabilityPolicy::CloudAsync)?;
    let (_, before_drop) = handle.snapshot_cache.load_family(old).unwrap();
    let safe = retire(&handle, old, false);
    retire(&handle, old, true)?;
    let current = create(&handle)?;
    let last = put_family(&handle, current, b"current", DurabilityPolicy::Strict)?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    device.power_loss_with(|_| 0);
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let (writer, cache, replay) =
        store.resume_cache(fs.clone(), [5; 16], memory.recovery_memtables(), &deadline)?;
    let (_restarted, handle) = start(CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
    let (_, snapshot) = handle.snapshot_cache.load_family(current).unwrap();

    // Assert
    assert_eq!(drained, [(b"default".to_vec(), first)]);
    assert!(matches!(safe, Err(MidgeError::UnflushedDataPresent { cf_id, .. }) if cf_id == old));
    assert!(current > old);
    assert_eq!(
        before_drop.get(b"previous", previous)?,
        Some(b"live".to_vec())
    );
    assert!(handle.snapshot_cache.load_family(old).is_none());
    assert_eq!(snapshot.get(b"previous", last)?, None);
    assert_eq!(snapshot.get(b"current", last)?, Some(b"live".to_vec()));
    assert_eq!(create(&handle)?, current);
    handle.shutdown(TIMEOUT)
}
