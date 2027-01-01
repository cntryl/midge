use super::{control, Arc, CloudStorage, ControlStore, Dialect, Fixture, Fs, OperationDeadline};
use crate::runtime::{
    memory::EngineMemory, next_request_id, state::CloudStartup, ConflictPolicy, Runtime,
    RuntimeConfig, RuntimeHandle, RuntimeMsg, RuntimeResponse, RuntimeState, TransactionOp,
    TransactionSubmission,
};
use cntryl_midge_core::{
    common::{MidgeError, MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT},
    simulation::crash_fs::CrashDevice,
};
use cntryl_midge_durability::wal::DurabilityPolicy;

mod backup;
mod families;
mod flush;
mod handoff;
mod inspect;
mod overlap;

fn start(startup: CloudStartup<'_>) -> MidgeResult<(Runtime, RuntimeHandle)> {
    let state = RuntimeState::try_from(startup)?;
    let config = RuntimeConfig {
        writer_epoch: state.writer_epoch,
        wal_durability_policy: DurabilityPolicy::CloudAsync,
        ..RuntimeConfig::default()
    };
    Runtime::new().0.start_with_config(state, config)
}

fn write(cf_id: u32, key: &'static [u8], policy: DurabilityPolicy) -> TransactionSubmission {
    TransactionSubmission {
        ops: vec![TransactionOp::Put {
            cf_id,
            key: key.into(),
            value: b"live".as_slice().into(),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: vec![],
        durability_policy: Some(policy),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
        charge: None,
        admission_timeout: None,
    }
}

fn put(handle: &RuntimeHandle, key: &'static [u8], policy: DurabilityPolicy) -> MidgeResult<u64> {
    put_family(handle, 0, key, policy)
}

fn put_family(
    handle: &RuntimeHandle,
    cf_id: u32,
    key: &'static [u8],
    policy: DurabilityPolicy,
) -> MidgeResult<u64> {
    match handle.send_apply_transaction_and_wait(next_request_id()?, write(cf_id, key, policy))? {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => Ok(last_sequence),
        RuntimeResponse::Error { error, .. } => Err(error),
        other => panic!("unexpected transaction response {other:?}"),
    }
}

fn strict(handle: &RuntimeHandle, key: &'static [u8]) -> MidgeResult<u64> {
    // The same two calls as a cloud_strict transaction on the facade.
    let sequence = put(handle, key, DurabilityPolicy::CloudAsync)?;
    match handle
        .send_and_wait_timeout(
            RuntimeMsg::SealWalForCloud {
                request_id: next_request_id()?,
                sequence,
                wait_for_ack: true,
            },
            TIMEOUT,
        )?
        .ok_or_else(|| MidgeError::Timeout("cloud seal timed out".into()))?
    {
        RuntimeResponse::Ok { .. } => Ok(sequence),
        RuntimeResponse::Error { error, .. } => Err(error),
        other => panic!("unexpected cloud seal response {other:?}"),
    }
}

fn shared_rows(store: &ControlStore) -> MidgeResult<Vec<(Vec<u8>, u64)>> {
    let mut rows = Vec::new();
    store.replay(&OperationDeadline::from_budget(TIMEOUT), |txn, row| {
        rows.push((row.key.to_vec(), txn.commit));
        Ok(())
    })?;
    Ok(rows)
}

/// Shutdown may checkpoint and retire every logged row. Read both sources
/// through a new owner and a fresh cache, pinned to the same selected root.
fn verify_released_rows(
    fixture: &Fixture,
    store: &ControlStore,
    expected: &[(Vec<u8>, u64)],
) -> MidgeResult<()> {
    use crate::runtime::{read_snapshot::CloudSnapshot, ReadSnapshot};
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let writer = store.acquire([8; 16], &deadline)?;
    let selected = writer.read_selection()?;
    let recovered = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    let view = ReadSnapshot::try_from(CloudSnapshot {
        fs: Arc::new(CrashDevice::new().fs()),
        selected: &selected,
        recovered: &recovered,
        family: 0,
        read_time_millis: 0,
        memory: &memory,
        deadline: &deadline,
    })?;
    for (key, sequence) in expected {
        assert_eq!(view.get(key, *sequence)?, Some(b"live".to_vec()));
        assert_eq!(view.get(key, u64::MAX)?, Some(b"live".to_vec()));
    }
    Ok(())
}

#[test]
fn should_recover_every_confirmed_cloud_transaction_when_restarting_the_runtime() -> MidgeResult<()>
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

    // Act
    let first = put(&handle, b"async", DurabilityPolicy::Strict)?;
    let private =
        store.recover_memtables(Some(&device.fs()), &deadline, memory.recovery_memtables())?;
    let second = strict(&handle, b"strict")?;
    let after_ack = shared_rows(&store)?;
    let third = put(&handle, b"shutdown", DurabilityPolicy::Strict)?;
    handle.shutdown(TIMEOUT)?;
    drop((runtime, handle));
    device.power_loss_with(|_| 0);
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let (writer, cache, replay) =
        store.resume_cache(fs.clone(), [5; 16], memory.recovery_memtables(), &deadline)?;
    let (restarted, handle) = start(CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
    let (_, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    let fourth = strict(&handle, b"reopened")?;
    let after_reopen = shared_rows(&store)?;

    // Assert
    assert_eq!(private.through, first);
    assert_eq!(
        after_ack,
        [(b"async".to_vec(), first), (b"strict".to_vec(), second)]
    );
    for (key, sequence) in [
        (b"async".as_slice(), first),
        (b"strict", second),
        (b"shutdown", third),
    ] {
        assert_eq!(snapshot.get(key, sequence)?, Some(b"live".to_vec()));
    }
    assert!(fourth > genesis.sequence_limit);
    assert_eq!(after_reopen, [(b"reopened".to_vec(), fourth)]);
    handle.shutdown(TIMEOUT)?;
    drop(restarted);
    Ok(())
}

#[test]
fn should_extend_both_grants_when_strict_writes_cross_the_initial_limits() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (store, mut genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    genesis.sequence_limit = 5;
    genesis.segment_limit = 3;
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

    // Act
    let mut commits = Vec::new();
    for key in [b"a", b"b", b"c", b"d"] {
        commits.push((key.to_vec(), strict(&handle, key)?));
    }
    handle.shutdown(TIMEOUT)?;
    drop(runtime);

    // Assert
    assert!(commits[1].1 > genesis.sequence_limit);
    assert!(commits.windows(2).all(|pair| pair[0].1 < pair[1].1));
    verify_released_rows(&fixture, &store, &commits)
}

#[test]
fn should_reject_a_foreign_filesystem_when_binding_a_private_cache() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (store, genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let device = CrashDevice::new();
    let other = CrashDevice::new();
    let path = fixture.directory.path();
    let memory = EngineMemory::new(&crate::OpenOptions::local(path).build()?);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let cache = writer.start_cache(Arc::new(device.fs()), [4; 16])?;
    let replay = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    let before = device.files();

    // Act
    let result = RuntimeState::try_from(CloudStartup {
        db_path: path,
        fs: Arc::new(other.fs()),
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    });

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert_eq!(before, device.files());
    assert_eq!(other.files().len(), 0);
    Ok(())
}

struct StrictCommitObservation {
    outcome: MidgeResult<u64>,
    rows: Vec<(Vec<u8>, u64)>,
    requests: Vec<(String, String)>,
}

/// Run one strict cloud commit against a versioned store with this fault, and
/// return its outcome with the rows that recovery reads from the store.
fn strict_commit_with_upload_fault(
    dialect: Dialect,
    corrupt: bool,
) -> MidgeResult<StrictCommitObservation> {
    let fixture = Fixture::new(dialect);
    fixture.state.lock().unwrap().versioned = true;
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
    {
        let mut state = fixture.state.lock().unwrap();
        state.requests.clear();
        state.corrupt_upload = corrupt;
        state.omit_receipts = !corrupt;
    }
    let outcome = strict(&handle, b"row");
    let requests = fixture.state.lock().unwrap().requests.clone();
    let rows = shared_rows(&store)?;
    drop((runtime, handle));
    Ok(StrictCommitObservation {
        outcome,
        rows,
        requests,
    })
}

#[test]
fn should_refuse_cloud_ack_when_upload_checksum_and_bytes_disagree_on_every_provider(
) -> MidgeResult<()> {
    // Arrange
    let dialects = [Dialect::S3, Dialect::Azure, Dialect::GcsXml];
    for dialect in dialects {
        // Act
        let StrictCommitObservation {
            outcome,
            rows,
            requests,
        } = strict_commit_with_upload_fault(dialect, true)?;

        // Assert
        assert!(
            requests
                .iter()
                .any(|(method, path)| method == "PUT" && path.contains("/wal/")),
            "{dialect:?}: upload fault was not exercised"
        );
        assert!(outcome.is_err(), "{dialect:?}: {outcome:?}");
        assert!(rows.is_empty(), "{dialect:?}: {rows:?}");
    }
    Ok(())
}

#[test]
fn should_verify_remote_bytes_when_provider_omits_checksum_receipts_on_every_provider(
) -> MidgeResult<()> {
    // Arrange
    let dialects = [Dialect::S3, Dialect::Azure, Dialect::GcsXml];
    for dialect in dialects {
        // Act
        let StrictCommitObservation {
            outcome,
            rows,
            requests,
        } = strict_commit_with_upload_fault(dialect, false)?;

        // Assert
        assert_eq!(rows, [(b"row".to_vec(), outcome?)], "{dialect:?}");
        assert!(
            requests
                .iter()
                .any(|(method, path)| method == "GET" && path.contains("/wal/")),
            "{dialect:?}: {requests:?}"
        );
    }
    Ok(())
}
