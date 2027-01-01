use super::super::super::{respond, NativeHttpServer};
use super::*;
use cntryl_midge_core::cloud_layout::CloudObjectLayout;
use crossbeam::channel::{bounded, Receiver, Sender, TryRecvError};

mod flush;
mod ranges;
mod reuse;

enum Pause {
    Upload,
    Table,
    Publication,
    Control(Receiver<PauseAt>),
}

enum PauseAt {
    Request,
    Reply,
}

// Only the writer uses this connection. The fixture's original endpoint can
// replay the same objects while a PUT or its reply is paused.
fn paused_writer(
    fixture: &Fixture,
    pause: Pause,
) -> (NativeHttpServer, Receiver<(String, Sender<()>)>) {
    let state = Arc::clone(&fixture.state);
    let wal = fixture.dialect.path(CloudObjectLayout::WAL_PREFIX);
    let tables = fixture.dialect.path(CloudObjectLayout::SST_PREFIX);
    let root = fixture.dialect.path(CloudObjectLayout::LEASE_OBJECT_KEY);
    let (entered, held) = bounded(1);
    let mut uploaded = false;
    let mut table_held = false;
    let server = NativeHttpServer::start(move |_, request| {
        if request.method == "PUT" {
            let segment = request.path.starts_with(&wal);
            uploaded |= segment;
            let publication = uploaded && request.path == root;
            if publication {
                uploaded = false;
            }
            let point = match &pause {
                Pause::Upload => segment.then_some(PauseAt::Request),
                // Shutdown can checkpoint another table. Only hold the
                // upload that the test explicitly releases.
                Pause::Table if !table_held && request.path.starts_with(&tables) => {
                    table_held = true;
                    Some(PauseAt::Request)
                }
                Pause::Publication => publication.then_some(PauseAt::Request),
                Pause::Control(armed) if request.path == root => armed.try_recv().ok(),
                Pause::Table | Pause::Control(_) => None,
            };
            if let Some(point) = point {
                let path = request.path.clone();
                let (release, permission) = bounded(1);
                if matches!(point, PauseAt::Reply) {
                    let response = respond(&mut state.lock().unwrap(), request);
                    entered.send((path, release)).ok()?;
                    permission.recv_timeout(TIMEOUT).ok()?;
                    return Some(response);
                }
                entered.send((path, release)).ok()?;
                permission.recv_timeout(TIMEOUT).ok()?;
            }
        }
        Some(respond(&mut state.lock().unwrap(), request))
    });
    (server, held)
}

fn start_writer(
    fixture: &Fixture,
    server: &NativeHttpServer,
) -> MidgeResult<(Runtime, RuntimeHandle)> {
    let backend = fixture.dialect.backend(server.endpoint.clone());
    let (store, genesis) = control(Arc::new(CloudStorage::new(backend, "db".into())));
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let path = fixture.directory.path();
    let memory = EngineMemory::new(&crate::OpenOptions::local(path).build()?);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let cache = writer.start_cache(fs.clone(), [4; 16])?;
    let replay = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    start(CloudStartup {
        db_path: path,
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })
}

fn request_strict(
    handle: &RuntimeHandle,
    key: &'static [u8],
) -> MidgeResult<(u64, Receiver<RuntimeResponse>)> {
    let sequence = put(handle, key, DurabilityPolicy::CloudAsync)?;
    let request_id = next_request_id()?;
    let msg = RuntimeMsg::SealWalForCloud {
        request_id,
        sequence,
        wait_for_ack: true,
    };
    let receipt = handle.router.register(request_id, msg.kind_name());
    handle.send(msg)?;
    Ok((sequence, receipt))
}

fn queue_put(handle: &RuntimeHandle, key: &'static [u8]) -> MidgeResult<Receiver<RuntimeResponse>> {
    queue_family_put(handle, 0, key)
}

fn queue_family_put(
    handle: &RuntimeHandle,
    cf_id: u32,
    key: &'static [u8],
) -> MidgeResult<Receiver<RuntimeResponse>> {
    let txn = write(cf_id, key, DurabilityPolicy::Strict);
    let (reply, receipt) = bounded(1);
    handle.send(RuntimeMsg::ApplyTransaction {
        request_id: next_request_id()?,
        ops: txn.ops,
        charge: txn.charge,
        assertions: txn.assertions,
        durability_policy: txn.durability_policy,
        start_sequence: txn.start_sequence,
        conflict_policy: txn.conflict_policy,
        response_tx: Some(reply),
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    })?;
    Ok(receipt)
}

fn wait_for_runtime_turn(handle: &RuntimeHandle) -> MidgeResult<()> {
    let processed = handle.send_and_wait_timeout(
        RuntimeMsg::GetRuntimeMetrics {
            request_id: next_request_id()?,
        },
        TIMEOUT,
    )?;
    assert!(matches!(
        processed,
        Some(RuntimeResponse::RuntimeMetricsSnapshot { .. })
    ));
    Ok(())
}

#[test]
fn should_keep_writes_in_order_when_a_cloud_grant_is_pending() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (arm, armed) = bounded(1);
    let (server, held) = paused_writer(&fixture, Pause::Control(armed));
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    // Five transactions consume fifteen of the sixteen initial IDs.
    for _ in 0..5 {
        put(&handle, b"initial", DurabilityPolicy::Strict)?;
    }
    arm.send(PauseAt::Request).unwrap();

    // Act
    let first = queue_put(&handle, b"first")?;
    let (_, release) = held.recv_timeout(TIMEOUT).unwrap();
    let second = queue_put(&handle, b"second")?;
    wait_for_runtime_turn(&handle)?;
    let pending = (first.try_recv(), second.try_recv());
    let (_, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    let before = snapshot.get(b"first", u64::MAX)?;
    release.send(()).unwrap();
    let commits = [first, second].map(|receipt| match receipt.recv_timeout(TIMEOUT).unwrap() {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => last_sequence,
        other => panic!("unexpected transaction response {other:?}"),
    });
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(matches!(
        pending,
        (Err(TryRecvError::Empty), Err(TryRecvError::Empty))
    ));
    assert_eq!(before, None);
    assert!(genesis.sequence_limit < commits[0] && commits[0] < commits[1]);
    verify_released_rows(
        &fixture,
        &shared,
        &[
            (b"first".to_vec(), commits[0]),
            (b"second".to_vec(), commits[1]),
        ],
    )
}

#[cfg(feature = "failpoints")]
#[test]
fn should_apply_writes_in_order_when_the_control_queue_has_no_room_for_a_grant() -> MidgeResult<()>
{
    // Arrange
    let scenario = fail::FailScenario::setup();
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, genesis) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (_arm, armed) = bounded(1);
    let (server, _held) = paused_writer(&fixture, Pause::Control(armed));
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    // Five transactions consume fifteen of the sixteen initial IDs.
    for _ in 0..5 {
        put(&handle, b"initial", DurabilityPolicy::Strict)?;
    }
    fail::cfg("midge::cloud::refuse_grant_request", "return").unwrap();

    // Act
    let first = queue_put(&handle, b"first")?;
    let second = queue_put(&handle, b"second")?;
    wait_for_runtime_turn(&handle)?;
    let pending = (first.try_recv(), second.try_recv());
    fail::remove("midge::cloud::refuse_grant_request");
    let commits = [first, second].map(|receipt| match receipt.recv_timeout(TIMEOUT).unwrap() {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => last_sequence,
        other => panic!("unexpected transaction response {other:?}"),
    });
    handle.shutdown(TIMEOUT)?;
    scenario.teardown();

    // Assert
    assert!(
        matches!(
            pending,
            (Err(TryRecvError::Empty), Err(TryRecvError::Empty))
        ),
        "{pending:?}"
    );
    assert!(genesis.sequence_limit < commits[0] && commits[0] < commits[1]);
    verify_released_rows(
        &fixture,
        &shared,
        &[
            (b"first".to_vec(), commits[0]),
            (b"second".to_vec(), commits[1]),
        ],
    )
}

#[test]
fn should_refuse_a_queued_old_id_when_the_family_drop_reply_follows_remote_selection(
) -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, _) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (arm, armed) = bounded(1);
    let (server, held) = paused_writer(&fixture, Pause::Control(armed));
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    let cf_id = families::create(&handle)?;
    let old = put_family(&handle, cf_id, b"old", DurabilityPolicy::Strict)?;
    let retained = strict(&handle, b"retained")?;
    assert_eq!(
        shared_rows(&shared)?,
        [(b"old".to_vec(), old), (b"retained".to_vec(), retained)]
    );
    arm.send(PauseAt::Request).unwrap();
    let (sequence, ack) = request_strict(&handle, b"before")?;
    let (_, release_wal) = held.recv_timeout(TIMEOUT).unwrap();
    let request_id = next_request_id()?;
    let retire = RuntimeMsg::ManifestDropColumnFamily {
        request_id,
        cf_id,
        discard_unflushed: true,
    };
    let receipt = handle.router.register(request_id, retire.kind_name());

    // Act
    handle.send(retire)?;
    wait_for_runtime_turn(&handle)?;
    assert!(matches!(receipt.try_recv(), Err(TryRecvError::Empty)));
    arm.send(PauseAt::Reply).unwrap();
    release_wal.send(()).unwrap();
    let (_, release_family) = held.recv_timeout(TIMEOUT).unwrap();
    let remote = shared_rows(&shared)?;
    let following = queue_family_put(&handle, cf_id, b"stale")?;
    wait_for_runtime_turn(&handle)?;
    let published = handle.durability_frontiers.load().wal_cloud_durable_seq;
    let confirmed = ack.recv_timeout(TIMEOUT).unwrap();
    let pending = (receipt.try_recv(), following.try_recv());
    let prior = handle.snapshot_cache.family_catalog();
    release_family.send(()).unwrap();
    let result = receipt.recv_timeout(TIMEOUT).unwrap();

    // Assert
    assert_eq!(published, sequence);
    assert_eq!(
        remote,
        [
            (b"retained".to_vec(), retained),
            (b"before".to_vec(), sequence)
        ]
    );
    assert!(matches!(confirmed, RuntimeResponse::Ok { .. }));
    assert!(matches!(
        pending,
        (Err(TryRecvError::Empty), Err(TryRecvError::Empty))
    ));
    assert_eq!(prior[&cf_id], "orders");
    assert!(matches!(result, RuntimeResponse::Ok { .. }));
    assert!(!handle.snapshot_cache.family_catalog().contains_key(&cf_id));
    assert!(matches!(
        following.recv_timeout(TIMEOUT).unwrap(),
        RuntimeResponse::Error {
            error: MidgeError::InvalidArgument(_),
            ..
        }
    ));
    assert!(families::create(&handle)? > cf_id);
    handle.shutdown(TIMEOUT)
}

#[test]
fn should_confirm_only_the_published_prefix_when_strict_cloud_seals_overlap() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, _) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (server, held) = paused_writer(&fixture, Pause::Upload);
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    let (first, first_ack) = request_strict(&handle, b"first")?;
    let (first_path, release_first) = held.recv_timeout(TIMEOUT).unwrap();

    // Act
    let (second, second_ack) = request_strict(&handle, b"second")?;
    // A later request on the same queue must complete before the first
    // upload resumes, so both seal requests overlap in the runtime.
    wait_for_runtime_turn(&handle)?;
    assert!(matches!(first_ack.try_recv(), Err(TryRecvError::Empty)));
    assert!(matches!(second_ack.try_recv(), Err(TryRecvError::Empty)));
    release_first.send(()).unwrap();
    let first_result = first_ack.recv_timeout(TIMEOUT).unwrap();
    let (second_path, release_second) = held.recv_timeout(TIMEOUT).unwrap();
    let prefix = shared_rows(&shared)?;
    let frontier = handle.durability_frontiers.load().wal_cloud_durable_seq;
    let pending = second_ack.try_recv();
    release_second.send(()).unwrap();

    // Assert
    assert!(second > first);
    assert_ne!(first_path, second_path);
    assert!(matches!(first_result, RuntimeResponse::Ok { .. }));
    assert_eq!(prefix, [(b"first".to_vec(), first)]);
    assert_eq!(frontier, first);
    assert!(matches!(pending, Err(TryRecvError::Empty)));
    assert!(matches!(
        second_ack.recv_timeout(TIMEOUT).unwrap(),
        RuntimeResponse::Ok { .. }
    ));
    assert_eq!(
        shared_rows(&shared)?,
        [(b"first".to_vec(), first), (b"second".to_vec(), second)]
    );
    handle.shutdown(TIMEOUT)
}

#[test]
fn should_drain_publication_when_shutdown_interrupts_a_pending_cloud_ack() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, _) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (server, held) = paused_writer(&fixture, Pause::Publication);
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    let (sequence, ack) = request_strict(&handle, b"pending")?;
    let (_, release) = held.recv_timeout(TIMEOUT).unwrap();

    // Act
    let shutdown = std::thread::spawn(move || handle.shutdown(TIMEOUT));
    // Shutdown rejects outstanding waiters before draining their uploads.
    // Receiving that rejection establishes entry into shutdown without a sleep.
    let result = ack.recv_timeout(TIMEOUT).unwrap();
    let before = shared_rows(&shared)?;
    let returned_early = shutdown.is_finished();
    release.send(()).unwrap();
    shutdown.join().unwrap()?;

    // Assert
    assert!(matches!(
        result,
        RuntimeResponse::Error {
            error: MidgeError::Busy(_),
            ..
        }
    ));
    assert!(!returned_early);
    assert_eq!(before.len(), 0);
    verify_released_rows(&fixture, &shared, &[(b"pending".to_vec(), sequence)])?;
    Ok(())
}
