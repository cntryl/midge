use super::super::{Arc, FsLeaderStore, LeaseClock, Root};
use super::{
    batch, candidate, frozen, journal, local, pending, recovered, row, CompressionPolicy,
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp, ResourceBudget, SkipListMemtable,
    DATABASE,
};
use cntryl_midge_core::{common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT, types::KeyState};

fn lose_writer(device: &CrashDevice, writer: local::Journal) -> Root {
    drop(writer);
    device.power_loss_with(|_| 0);
    let cut = local::read(&device.fs(), DATABASE).unwrap();
    let lease = FsLeaderStore::new(Arc::new(device.fs()), LeaseClock::default());
    lease
        .release_if_owner(&hex::encode(cut.owner), cut.epoch)
        .unwrap();
    cut
}

#[test]
fn should_restore_unlogged_rows_and_only_replay_the_suffix_after_a_prepared_flush() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let source = frozen();
    source
        .put_with_seq(b"extra".to_vec(), b"value".to_vec(), 4, None)
        .unwrap();
    let factory = local::TableFactory::new(&log, 0, 4096, CompressionPolicy::None).unwrap();
    let flush = factory.flush(&source, 5, &memory).unwrap();
    let table = flush.id();
    log.prepare_flush([10; 16], flush).unwrap();
    log.append(batch(6, 1), [Ok([row(7)])]).unwrap();
    log.sync_group([12; 16]).unwrap();
    let cut = lose_writer(&device, log);
    let (before, old_rows) = recovered(&device);

    // Act
    let (mut resumed, replay) =
        local::open(Arc::new(device.fs()), [9; 16], &memory, TIMEOUT).unwrap();
    let current = local::read(&device.fs(), DATABASE).unwrap();
    let (selected, rows) = recovered(&device);
    let stale = resumed.append(batch(9, 1), [Ok([row(10)])]);
    let first = cut.sequence_limit + 1;
    resumed
        .append(batch(first, 1), [Ok([row(first + 1)])])
        .unwrap();
    resumed.sync_group([13; 16]).unwrap();
    lose_writer(&device, resumed);
    let (again, remaining) = recovered(&device);

    // Assert
    assert_eq!(old_rows, [2, 7]);
    assert_eq!(rows, [7]);
    assert_eq!(remaining, [7, first + 1]);
    let suffix = &replay.memtables[&0];
    assert!(matches!(
        suffix.get_key_state_at_with_time(b"key", 5, 0).unwrap(),
        KeyState::Absent
    ));
    assert!(matches!(
        suffix.get_key_state_at_with_time(b"key", 8, 0).unwrap(),
        KeyState::Value(_, 7, Some(123), _)
    ));
    let (level, proof) = again.tables().next().unwrap();
    let fs = device.fs();
    let reader = proof.open_local(&fs, memory.into()).unwrap();
    assert!(matches!(
        reader.get(b"extra", 5, 0).unwrap(),
        KeyState::Value(value, 4, None, _) if value == b"value"[..]
    ));
    assert_eq!(level, 0);
    assert_eq!(proof.id(), table);
    assert_eq!(again.tables().count(), 1);
    assert!(before.pending([10; 16]));
    assert!(!selected.pending([10; 16]));
    assert_eq!(selected.family_frontier(0).unwrap(), 5);
    assert_eq!(replay.through, 8);
    assert_eq!(replay.stats.record_count, 1);
    assert_eq!(replay.root, current);
    assert_eq!(current.owner, [9; 16]);
    assert!(current.epoch > cut.epoch);
    assert!(current.active.unwrap().segment > cut.segment_limit);
    assert!(stale.is_err());
}

#[test]
fn should_retire_but_retain_the_inputs_when_reopening_a_prepared_compaction() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let mut log = pending(&device);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    let output = candidate(&device, [13; 16]);
    log.prepare_compaction([14; 16], vec![[11; 16]], 1, vec![output.clone()])
        .unwrap();
    lose_writer(&device, log);
    let (prior, _) = recovered(&device);
    let input = prior.tables().next().unwrap().1.id();

    // Act
    let (resumed, replay) = local::open(Arc::new(device.fs()), [9; 16], &memory, TIMEOUT).unwrap();
    let cut = lose_writer(&device, resumed);
    let (after, rows) = recovered(&device);

    // Assert
    assert!(replay.memtables.is_empty());
    assert_eq!(rows, Vec::<u64>::new());
    let fs = device.fs();
    let proof = after.tables().next().unwrap().1;
    let reader = proof.open_local(&fs, memory.into()).unwrap();
    assert!(matches!(
        reader.get(b"key", 3, 100).unwrap(),
        KeyState::Value(_, 2, Some(123), _)
    ));
    assert!(matches!(
        reader.get(b"key", 3, 124).unwrap(),
        KeyState::Tombstone(2)
    ));
    assert_eq!(after.tables().collect::<Vec<_>>(), [(1, &output)]);
    assert!(after.retired(input.table));
    assert!(device.files().contains_key(&input.name()));
    assert!(prior.pending([14; 16]));
    assert!(!after.pending([14; 16]));
    assert_eq!(cut, replay.root);
}

#[test]
fn should_keep_the_pending_flush_and_burn_ids_when_recovery_publication_fails() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let original = lose_writer(&device, pending(&device));
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 3, // Reservation and rotation precede intent publication.
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let failed = local::open(Arc::new(device.fs()), [8; 16], &memory, TIMEOUT);
    device.power_loss_with(|_| 0);
    let intermediate = local::read(&device.fs(), DATABASE).unwrap();
    let (before, rows) = recovered(&device);
    let (resumed, replay) = local::open(Arc::new(device.fs()), [9; 16], &memory, TIMEOUT).unwrap();
    let cut = lose_writer(&device, resumed);
    let (after, remaining) = recovered(&device);

    // Assert
    assert!(device.fired(fault));
    assert!(failed.is_err());
    assert!(intermediate.sequence_limit > original.sequence_limit);
    assert!(before.pending([10; 16]));
    assert_eq!(rows, [2]);
    assert!(cut.sequence_limit > intermediate.sequence_limit);
    assert!(cut.active.unwrap().segment > intermediate.segment_limit);
    assert_eq!(replay.root, cut);
    assert!(!after.pending([10; 16]));
    assert_eq!(after.tables().next().unwrap().1.id().table, [11; 16]);
    assert_eq!(remaining, Vec::<u64>::new());
}

#[test]
fn should_resume_the_remaining_flush_when_recovery_stops_after_compaction() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let mut log = pending(&device);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    let replacement = candidate(&device, [13; 16]);
    log.prepare_compaction([14; 16], vec![[11; 16]], 1, vec![replacement.clone()])
        .unwrap();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let source = SkipListMemtable::new();
    source
        .put_with_seq(b"key".to_vec(), vec![], 5, Some(123))
        .unwrap();
    let factory = local::TableFactory::new(&log, 0, 4096, CompressionPolicy::None).unwrap();
    let flush = factory.flush(&source, 6, &memory).unwrap();
    let table = flush.id();
    log.prepare_flush([15; 16], flush).unwrap();
    lose_writer(&device, log);
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 4, // The reservation, rotation and compaction have succeeded.
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let failed = local::open(Arc::new(device.fs()), [8; 16], &memory, TIMEOUT);
    device.power_loss_with(|_| 0);
    let (partial, rows) = recovered(&device);
    let (resumed, replay) = local::open(Arc::new(device.fs()), [9; 16], &memory, TIMEOUT).unwrap();
    lose_writer(&device, resumed);
    let (after, remaining) = recovered(&device);

    // Assert
    assert!(device.fired(fault));
    assert!(failed.is_err());
    assert_eq!(rows, [5]);
    assert_eq!(remaining, Vec::<u64>::new());
    assert!(replay.memtables.is_empty());
    assert_eq!(partial.tables().collect::<Vec<_>>(), [(1, &replacement)]);
    assert!(partial.retired([11; 16]));
    assert!(partial.pending([15; 16]));
    assert_eq!(partial.family_frontier(0).unwrap(), 3);
    assert_eq!(after.family_frontier(0).unwrap(), 6);
    assert_eq!(after.pending_count(), 0);
    assert!(after.retired([11; 16]));
    assert_eq!(after.tables().count(), 2);
    assert!(after.tables().any(|entry| entry == (1, &replacement)));
    assert!(after
        .tables()
        .any(|(level, file)| level == 0 && file.id() == table));
}
