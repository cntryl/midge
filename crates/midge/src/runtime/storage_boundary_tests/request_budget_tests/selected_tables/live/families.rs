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

pub(super) fn retire(
    handle: &RuntimeHandle,
    cf_id: u32,
    discard_unflushed: bool,
) -> MidgeResult<()> {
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
fn should_age_replayed_families_by_sealed_segments_when_takeover_skips_reserved_ids(
) -> MidgeResult<()> {
    for same_cache in [false, true] {
        // Arrange
        let fixture = Fixture::new(Dialect::GcsXml);
        let device = CrashDevice::new();
        let memory =
            EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        let (store, startup) =
            flush::startup_with_clock(&fixture, &device, &memory, clock.clone())?;
        let (runtime, handle) = start(startup)?;
        let orders = create(&handle)?;
        strict(&handle, b"first")?;
        let last = put_family(&handle, orders, b"second", DurabilityPolicy::Strict)?;
        let seal = RuntimeMsg::SealWalForCloud {
            request_id: next_request_id()?,
            sequence: last,
            wait_for_ack: true,
        };
        assert!(matches!(
            handle.send_and_wait_timeout(seal, TIMEOUT)?,
            Some(RuntimeResponse::Ok { .. })
        ));
        // Preserve two real WAL segments across takeover. A clean release
        // would checkpoint both families and reset their segment ages.
        clock.advance(std::time::Duration::from_secs(120));
        let _ = handle.shutdown(TIMEOUT);
        drop((runtime, handle));

        // Act
        let startup = if same_cache {
            flush::restart_tables(&fixture, &device, &store, &memory)?
        } else {
            let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
            let deadline = OperationDeadline::from_budget(TIMEOUT);
            let (writer, cache, replay) = store.start_fresh_cache(
                fs.clone(),
                [5; 16],
                memory.recovery_memtables(),
                &deadline,
            )?;
            CloudStartup {
                db_path: fixture.directory.path(),
                fs,
                writer,
                cache,
                replay,
                memory: &memory,
                timeout: TIMEOUT,
                deadline,
            }
        };
        let tip = startup.writer.wal_tip().expect("two published commits");
        let mut recovered = RuntimeState::try_from(startup)?;

        // Assert
        // A reused cache also seals its empty private tail. It adds one real
        // member to the catalog without advancing the last committed sequence.
        let tail = u64::from(same_cache);
        assert_eq!(tip.last_sequence, last);
        assert_eq!(tip.segment, 2 + tail);
        assert_eq!(recovered.active_memtable_wal_segment_gap(0), 2 + tail);
        assert_eq!(recovered.active_memtable_wal_segment_gap(orders), 1 + tail);
        assert!(recovered
            .next_flush_candidate(crate::runtime::state::EventualFlush::SegmentGap)
            .is_none());
        recovered.limits.eventual_flush_segment_gap = 2 + tail;
        let candidate = recovered
            .next_flush_candidate(crate::runtime::state::EventualFlush::SegmentGap)
            .expect("actual segment pressure must still trigger a flush");
        assert_eq!(candidate.cf_id, 0);
    }
    Ok(())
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
