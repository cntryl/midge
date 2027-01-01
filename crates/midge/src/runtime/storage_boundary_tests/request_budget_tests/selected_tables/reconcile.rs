use super::{
    frozen_rows, stage_table, Arc, CloudStorage, ControlStore, Dialect, Duration, EntryType,
    Fixture, Genesis, MidgeError, OperationDeadline, Point, ResourceBudget, TableId, Transaction,
    TxnBatchRecord, WalOpKind, ID,
};
use crate::runtime::{memory::EngineMemory, read_snapshot::CloudSnapshot, ReadSnapshot};
use cntryl_midge_core::{
    cloud_layout::CloudObjectLayout,
    common::MidgeResult,
    simulation::{
        clock::SimulatedClock,
        crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
    },
};
use cntryl_midge_durability::selection::local::CacheJournal;

const EXPIRED: Duration = Duration::from_secs(34);
const OUTPUT: TableId = TableId { family: 0, ..ID };

fn append(cache: &mut CacheJournal, begin: u64, key: &'static [u8]) -> MidgeResult<()> {
    let txn = Transaction {
        id: begin,
        family: 0,
        begin,
        commit: begin + 2,
    };
    let row = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: bytes::Bytes::from_static(key),
        value: Some(bytes::Bytes::from_static(b"v")),
        seq: begin + 1,
        expiration: None,
        range_end: None,
    };
    cache.append(txn, [Ok([row])])
}

// One logged row through 3, an unlogged row at 4, and a private suffix
// through 7. Only the prepared output contains the unlogged row.
fn interrupted_flush(
    fixture: &Fixture,
    device: &CrashDevice,
    clock: &SimulatedClock,
    deadline: &OperationDeadline,
) -> MidgeResult<ControlStore> {
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let store = ControlStore::new(
        cloud.clone(),
        ID.database,
        Arc::new(clock.clone()),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )?;
    let genesis = Genesis {
        database: ID.database,
        owner: [1; 16],
        epoch: 1,
        publication: [2; 16],
        sequence_limit: 16,
        segment_limit: 8,
    };
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([3; 16], genesis, deadline)?;
    let mut cache = writer.start_cache(Arc::new(device.fs()), [4; 16])?;
    append(&mut cache, 1, b"k")?;
    let prefix = cache.rotate([5; 16])?;
    let uploaded =
        writer
            .upload_plan()?
            .stage_cached(&device.fs(), prefix.segment, &memory, deadline)?;
    writer.publish_wal([6; 16], &uploaded, deadline)?;
    let source = frozen_rows();
    source.put_with_seq(b"unlogged".to_vec(), b"v".to_vec(), 4, None)?;
    let rows = [(b"k".as_slice(), 2), (b"unlogged".as_slice(), 4)];
    let local = stage_table(
        fixture,
        OUTPUT,
        rows.into_iter().map(|(key, sequence)| Point {
            key: key.to_vec(),
            sequence,
            value: Some(b"v".to_vec()),
            expiration: None,
            op_type: EntryType::Put,
        }),
    );
    let proof = OUTPUT
        .verify_flush(local.as_ref(), &source, 4, &memory)?
        .bind_remote(&cloud, deadline, &memory)?;
    writer.prepare_flush([8; 16], proof, deadline)?;
    assert_eq!(writer.create_family("kept", [9; 16], deadline)?, 1);
    append(&mut cache, 5, b"later")?;
    cache.sync_group([10; 16])?;
    let expired = OperationDeadline::from_budget(Duration::ZERO);
    assert!(writer.commit_intent([8; 16], [11; 16], &expired).is_err());
    assert!(writer.catalog().pending([8; 16]));
    drop((cache, writer));
    device.power_loss_with(|_| 0);
    Ok(store)
}

#[test]
fn should_replay_only_the_private_suffix_when_settling_a_prepared_cloud_flush() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let clock = SimulatedClock::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let store = interrupted_flush(&fixture, &device, &clock, &deadline)?;
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let resume = |id| {
        store.resume_cache(
            Arc::new(device.fs()),
            [id; 16],
            memory.recovery_memtables(),
            &deadline,
        )
    };
    let prepared = store.read(&deadline)?;
    let busy = resume(12);
    assert!(matches!(busy, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(store.read(&deadline)?, prepared);
    clock.advance(EXPIRED);
    // Interrupt after the shared CAS but before the new private ROOT.
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let interrupted = resume(13);
    let committed = store.read(&deadline)?;
    device.power_loss_with(|_| 0);
    clock.advance(EXPIRED);
    let (writer, cache, replay) = resume(14)?;
    let selected = writer.read_selection()?;
    let snapshot = ReadSnapshot::try_from(CloudSnapshot {
        fs: Arc::new(device.fs()),
        selected: &selected,
        recovered: &replay,
        family: 0,
        read_time_millis: 0,
        memory: &memory,
        deadline: &deadline,
    })?;

    // Assert
    assert!(interrupted.is_err());
    assert!(device.fired(fault));
    assert_eq!(committed.owner, [13; 16]);
    assert_eq!(committed.manifest.id, committed.publication);
    assert_eq!(committed.intents.id, committed.publication);
    assert_eq!(replay.root.manifest, committed.manifest);
    assert_eq!(replay.root.intents, committed.intents);
    assert_eq!(selected.root(), &replay.root);
    assert_eq!(
        cache.selected()?.remote_ancestor,
        Some(replay.root.identity()?)
    );
    assert!(!selected.has_pending_intents());
    assert_eq!(selected.catalog().family_id("kept"), Some(1));
    assert_eq!(selected.catalog().family_frontier(0)?, 4);
    assert_eq!(selected.catalog().tables().count(), 1);
    assert_eq!(replay.through, 7);
    assert!(!replay.memtables[&0].contains_key_sequence(b"k", 2));
    assert!(replay.memtables[&0].contains_key_sequence(b"later", 6));
    assert_eq!(snapshot.get(b"k", 7)?, Some(b"v".to_vec()));
    assert_eq!(snapshot.get(b"unlogged", 7)?, Some(b"v".to_vec()));
    assert_eq!(snapshot.get(b"later", 7)?, Some(b"v".to_vec()));
    Ok(())
}

// This version selects a compaction in one step. Earlier versions could stop
// between preparing and settling one.
#[test]
fn should_finish_a_prepared_cloud_compaction_when_an_older_writer_left_it() -> MidgeResult<()> {
    // Arrange: the merge collected every row, so it has no output.
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let clock = SimulatedClock::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let store = interrupted_flush(&fixture, &device, &clock, &deadline)?;
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let resume = |id| {
        clock.advance(EXPIRED);
        store.resume_cache(
            Arc::new(device.fs()),
            [id; 16],
            memory.recovery_memtables(),
            &deadline,
        )
    };
    let (mut writer, cache, _) = resume(12)?;
    writer.prepare_compaction([20; 16], vec![OUTPUT.table], 1, vec![], &deadline)?;
    let selected_before = writer.catalog().tables().count();
    drop((cache, writer));
    device.power_loss_with(|_| 0);

    // Act
    let (writer, _cache, replay) = resume(13)?;

    // Assert
    assert_eq!(selected_before, 1);
    assert_eq!(writer.catalog().pending_count(), 0);
    assert_eq!(writer.catalog().tables().count(), 0);
    assert!(writer.catalog().retired(OUTPUT.table));
    assert_eq!(writer.catalog().family_frontier(0)?, 4);
    assert!(replay.memtables[&0].contains_key_sequence(b"later", 6));
    Ok(())
}

#[test]
fn should_retain_both_selections_when_a_prepared_cloud_output_loses_its_proof() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let clock = SimulatedClock::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let store = interrupted_flush(&fixture, &device, &clock, &deadline)?;
    clock.advance(EXPIRED);
    let control = fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY);
    let before = device.files();
    let path = fixture.dialect.path(&OUTPUT.remote_key());
    let (bytes, version) = fixture.object(&OUTPUT.remote_key());
    let mut damaged = bytes.clone();
    damaged[0] ^= 1;
    let memory = ResourceBudget::new(1024 * 1024);
    for output in [None, Some((bytes, version + 1)), Some((damaged, version))] {
        {
            let mut state = fixture.state.lock().unwrap();
            state.objects.remove(&path);
            if let Some(output) = output {
                state.objects.insert(path.clone(), output);
            }
        }

        // Act
        let refused = store.resume_cache(Arc::new(device.fs()), [12; 16], &memory, &deadline);
        let fresh = CrashDevice::new();
        let lost = store.start_fresh_cache(Arc::new(fresh.fs()), [13; 16], &memory, &deadline);

        // Assert
        assert!(
            matches!(refused, Err(MidgeError::Corruption(_))),
            "resume returned {:?}",
            refused.err()
        );
        assert_eq!(fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY), control);
        assert!(matches!(lost, Err(MidgeError::Corruption(_))));
        assert!(fresh.files().is_empty());
        assert_eq!(device.files(), before);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn should_require_the_prepared_unlogged_output_before_accepting_a_handoff() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = super::control(cloud.clone());
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let source = frozen_rows();
    let output = super::remote_flush(&fixture, &cloud, &deadline, &source, 3);
    let key = output.id().remote_key();
    writer.prepare_flush([4; 16], output, &deadline)?;
    let prepared = store.read(&deadline)?;
    writer.offer_handoff([6; 16], &prepared, &deadline)?;
    let control = fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY);
    let offer = store.pending_handoff([6; 16], &deadline)?;
    let path = fixture.dialect.path(&key);
    let original = fixture.object(&key);
    let mut damaged = original.clone();
    damaged.0[0] ^= 1;
    let fresh = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);

    // Act
    // The provider still claims the pinned generation. Only a full content
    // check can reject this altered copy of the sole unlogged row.
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .insert(path.clone(), damaged);
    let rejected =
        offer.accept_fresh_cache(Arc::new(fresh.fs()), memory.recovery_memtables(), &deadline);
    assert!(matches!(rejected, Err(MidgeError::Corruption(_))));
    assert!(fresh.files().is_empty());
    assert_eq!(fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY), control);
    fixture.state.lock().unwrap().objects.insert(path, original);
    let (writer, cache, replay) = store
        .pending_handoff([6; 16], &deadline)?
        .accept_fresh_cache(Arc::new(fresh.fs()), memory.recovery_memtables(), &deadline)?;
    let selected = writer.read_selection()?;

    // Assert
    assert_eq!(selected.root(), &replay.root);
    assert_eq!(replay.root.predecessor, prepared.identity()?);
    assert_eq!(
        cache.selected()?.remote_ancestor,
        Some(replay.root.identity()?)
    );
    assert!(!selected.has_pending_intents());
    assert_eq!(selected.catalog().family_frontier(0)?, 3);
    assert!(replay.memtables.is_empty());
    let snapshot = ReadSnapshot::try_from(CloudSnapshot {
        fs: Arc::new(fresh.fs()),
        selected: &selected,
        recovered: &replay,
        family: 0,
        read_time_millis: 0,
        memory: &memory,
        deadline: &deadline,
    })?;
    assert_eq!(snapshot.get(b"k", 3)?, Some(b"v".to_vec()));
    Ok(())
}

#[test]
fn should_settle_only_shared_history_when_restarting_with_a_fresh_cache() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let lost = CrashDevice::new();
    let clock = SimulatedClock::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let store = interrupted_flush(&fixture, &lost, &clock, &deadline)?;
    clock.advance(EXPIRED);
    let fresh = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);

    // Act
    let (writer, cache, replay) = store.start_fresh_cache(
        Arc::new(fresh.fs()),
        [12; 16],
        memory.recovery_memtables(),
        &deadline,
    )?;
    let selected = writer.read_selection()?;

    // Assert
    assert!(!selected.has_pending_intents());
    assert_eq!(selected.catalog().family_frontier(0)?, 4);
    assert_eq!(selected.catalog().family_id("kept"), Some(1));
    assert_eq!(selected.wal_through(), 3);
    assert_eq!(selected.root(), &replay.root);
    assert_eq!(
        cache.selected()?.remote_ancestor,
        Some(replay.root.identity()?)
    );
    assert!(replay.memtables.is_empty());
    let snapshot = ReadSnapshot::try_from(CloudSnapshot {
        fs: Arc::new(fresh.fs()),
        selected: &selected,
        recovered: &replay,
        family: 0,
        read_time_millis: 0,
        memory: &memory,
        deadline: &deadline,
    })?;
    assert_eq!(snapshot.get(b"k", 4)?, Some(b"v".to_vec()));
    assert_eq!(snapshot.get(b"unlogged", 4)?, Some(b"v".to_vec()));
    assert_eq!(snapshot.get(b"later", 7)?, None);
    Ok(())
}
