use super::super::super::ID;
use super::*;

#[test]
fn should_fence_stale_views_when_the_committed_cloud_table_cannot_be_pinned() -> MidgeResult<()> {
    check_failed_pin(Publication::Flush)
}

#[test]
fn should_fence_writes_when_a_committed_cloud_compaction_cannot_be_pinned() -> MidgeResult<()> {
    check_failed_pin(Publication::Compaction)
}

#[derive(Clone, Copy)]
enum Publication {
    Flush,
    Compaction,
}

fn check_failed_pin(publication: Publication) -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (arm, armed) = bounded(2);
    let (server, held) = paused_writer(&fixture, Pause::Control(armed));
    let (runtime, handle) = start_writer(&fixture, &server)?;
    strict(&handle, b"frozen")?;
    let request_id = next_request_id()?;
    let msg = match publication {
        Publication::Flush => RuntimeMsg::FlushMemtable {
            request_id,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        Publication::Compaction => {
            super::super::flush::flush(&handle, 0)?;
            // An overlapping key forces a replacement with an independently
            // pinned generation. Disjoint runs only change catalog levels.
            strict(&handle, b"frozen")?;
            strict(&handle, b"second")?;
            super::super::flush::flush(&handle, 0)?;
            RuntimeMsg::CompactAll { request_id }
        }
    };
    let (cut, pinned) = handle.snapshot_cache.load_family(0).unwrap();
    let inputs: Vec<_> = fixture
        .state
        .lock()
        .unwrap()
        .objects
        .keys()
        .cloned()
        .collect();
    arm.send(PauseAt::Reply).unwrap();
    arm.send(PauseAt::Reply).unwrap();
    let receipt = handle.router.register(request_id, msg.kind_name());

    // Act
    handle.send(msg)?;
    let (_, prepared) = held.recv_timeout(TIMEOUT).unwrap();
    prepared.send(()).unwrap();
    let (_, committed) = held.recv_timeout(TIMEOUT).unwrap();
    // The conditional commit is already visible. Simulate a changed
    // generation only during the worker's subsequent open.
    let prefix = fixture.dialect.path(CloudObjectLayout::SST_PREFIX);
    let replacement = {
        let mut state = fixture.state.lock().unwrap();
        state
            .objects
            .iter_mut()
            .find(|(key, _)| key.starts_with(&prefix) && !inputs.contains(key))
            .map(|(key, (_, version))| {
                let generation = *version;
                *version += 1;
                (key.clone(), generation)
            })
    };
    committed.send(()).unwrap();
    let (key, generation) = replacement.expect("publication must upload a fresh SST");
    let result = receipt.recv_timeout(TIMEOUT).unwrap();
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .get_mut(&key)
        .unwrap()
        .1 = generation;
    let refused = put(&handle, b"forbidden", DurabilityPolicy::Strict);
    let shutdown = handle.shutdown(TIMEOUT);
    drop((runtime, handle));

    // Assert
    assert!(
        matches!(
            result,
            RuntimeResponse::Error {
                error: MidgeError::OutcomeUnknown(_),
                ..
            }
        ),
        "{result:?}"
    );
    assert!(matches!(refused, Err(MidgeError::Fenced(_))), "{refused:?}");
    assert!(
        matches!(shutdown, Err(MidgeError::Fenced(_))),
        "{shutdown:?}"
    );
    assert_eq!(pinned.get(b"frozen", cut)?, Some(b"live".to_vec()));
    if matches!(publication, Publication::Compaction) {
        assert_eq!(pinned.get(b"second", cut)?, Some(b"live".to_vec()));
    }
    verify_committed_table(&fixture, cut, publication)
}

fn verify_committed_table(
    fixture: &Fixture,
    sequence: u64,
    publication: Publication,
) -> MidgeResult<()> {
    use crate::runtime::{read_snapshot::CloudSnapshot, ReadSnapshot};
    use cntryl_midge_core::simulation::clock::SimulatedClock;
    use std::time::Duration;

    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let clock = SimulatedClock::new();
    let store = ControlStore::new(
        Arc::new(CloudStorage::new(fixture.backend(), "db".into())),
        ID.database,
        Arc::new(clock.clone()),
        Duration::from_secs(60),
        Duration::from_secs(1),
    )?;
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    assert!(matches!(
        store.acquire([8; 16], &deadline),
        Err(MidgeError::LeaseHeld(_))
    ));
    clock.advance(Duration::from_secs(120));
    let writer = store.acquire([8; 16], &deadline)?;
    let selected = writer.read_selection()?;
    assert_eq!(selected.catalog().family_frontier(0)?, sequence);
    assert_eq!(selected.catalog().tables().count(), 1);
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
    assert_eq!(view.get(b"frozen", sequence)?, Some(b"live".to_vec()));
    if matches!(publication, Publication::Compaction) {
        assert!(selected.catalog().tables().all(|(level, _)| level > 0));
        assert_eq!(view.get(b"second", sequence)?, Some(b"live".to_vec()));
    }
    assert_eq!(view.get(b"forbidden", u64::MAX)?, None);
    Ok(())
}

#[test]
fn should_keep_a_newer_private_append_when_the_cloud_table_upload_is_held() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let (shared, _) = control(Arc::new(CloudStorage::new(fixture.backend(), "db".into())));
    let (server, held) = paused_writer(&fixture, Pause::Table);
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    let first = put(&handle, b"frozen", DurabilityPolicy::Strict)?;
    let request_id = next_request_id()?;
    let msg = RuntimeMsg::FlushMemtable {
        request_id,
        cf_id: 0,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    };
    let receipt = handle.router.register(request_id, msg.kind_name());

    // Act
    handle.send(msg)?;
    let (_, release) = held.recv_timeout(TIMEOUT).unwrap();
    let prefix = shared_rows(&shared)?;
    let later = put(&handle, b"active", DurabilityPolicy::CloudAsync)?;
    let pending = receipt.try_recv();
    release.send(()).unwrap();
    let result = receipt.recv_timeout(TIMEOUT).unwrap();
    let (_, view) = handle.snapshot_cache.load_family(0).unwrap();
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert_eq!(prefix, [(b"frozen".to_vec(), first)]);
    assert!(later > first);
    assert!(matches!(pending, Err(TryRecvError::Empty)));
    assert!(matches!(result, RuntimeResponse::Ok { .. }), "{result:?}");
    assert_eq!(view.get(b"frozen", later)?, Some(b"live".to_vec()));
    assert_eq!(view.get(b"active", later)?, Some(b"live".to_vec()));
    verify_released_rows(
        &fixture,
        &shared,
        &[(b"frozen".to_vec(), first), (b"active".to_vec(), later)],
    )
}
