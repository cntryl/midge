use super::super::{cache::append_one, Arc, FsLeaderStore, LeaseClock, WRITER};
use super::{
    journal, local, recovered, CompressionPolicy, CrashDevice, Fault, FaultEffect, FaultError,
    FaultOp, ResourceBudget, DATABASE,
};
use cntryl_midge_core::common::{MidgeError, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT};
use cntryl_midge_core::types::KeyState;
use local::{CatalogEdit, CatalogOutcome, TableFactory};
use std::time::Duration;

#[test]
fn should_require_the_exact_durable_cut_when_publishing_family_edits() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (writer, handle) = journal(&device).into_writer_with_catalog(memory).unwrap();
    let old = handle.selected(TIMEOUT).unwrap();
    let prefix = writer.selected_prefix().unwrap();
    let create = || CatalogEdit::CreateFamily("events".into());
    append_one(writer.as_ref(), 1);

    // Act
    let busy = handle.publish(old.root(), [10; 16], create(), TIMEOUT);
    assert_eq!(writer.selected_prefix(), Some(prefix));
    assert_eq!(&local::read(&device.fs(), DATABASE).unwrap(), old.root());
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let synced = writer.selected_prefix().unwrap();
    let stale = handle.publish(old.root(), [11; 16], create(), TIMEOUT);
    let durable = handle.selected(TIMEOUT).unwrap();
    let created = handle
        .publish(durable.root(), [12; 16], create(), TIMEOUT)
        .unwrap();
    let live = handle.selected(TIMEOUT).unwrap();
    let dropped = handle
        .publish(live.root(), [13; 16], CatalogEdit::DropFamily(1), TIMEOUT)
        .unwrap();

    // Assert
    assert!(matches!(busy, Err(MidgeError::Busy(_))));
    assert!(matches!(stale, Err(MidgeError::WriteConflict(_))));
    assert_eq!(synced.through, 3);
    assert_eq!(writer.selected_prefix(), Some(synced));
    assert_eq!(created, CatalogOutcome::Created(1));
    assert_eq!(dropped, CatalogOutcome::Published);
    assert_eq!(old.catalog().family_id("events"), None);
    assert_eq!(live.catalog().family_id("events"), Some(1));
    assert!(old.catalog().validate_root(durable.root()).is_err());
    live.catalog().validate_root(live.root()).unwrap();
    drop(writer);
    assert!(matches!(
        handle.selected(TIMEOUT),
        Err(MidgeError::Fenced(_))
    ));
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);
    assert_eq!(catalog.family_id("events"), None);
    assert_eq!(rows, [2]);
}

#[test]
fn should_preserve_the_selection_when_admission_fails() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (_writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    let old = handle.selected(TIMEOUT).unwrap();
    assert!(memory.used() > 0);
    let pressure = memory
        .reserve(memory.limit() - memory.used(), "test")
        .unwrap();

    // Act
    let denied = handle.selected(TIMEOUT);
    drop(pressure);
    let expired = handle.publish(
        old.root(),
        [10; 16],
        CatalogEdit::CreateFamily("too late".into()),
        Duration::ZERO,
    );
    let observed = handle.selected(TIMEOUT).unwrap();

    // Assert
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(expired, Err(MidgeError::Timeout(_))));
    assert_eq!(observed.root(), old.root());
    drop((observed, old));
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_preserve_the_wal_suffix_when_preparing_a_flush_after_later_barriers() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let old = handle.selected(TIMEOUT).unwrap();
    let wal = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let source = &wal.memtables[&0];
    let factory = TableFactory::from_selection(&old, 0, 4096, CompressionPolicy::None).unwrap();
    let table = factory.flush(source, wal.through, &memory).unwrap().id();
    let flush = |through| CatalogEdit::PrepareFlush {
        table,
        source: source.clone(),
        through,
    };

    // Act
    for begin in [4, 7] {
        append_one(writer.as_ref(), begin);
        writer.sync_with_timeout(TIMEOUT).unwrap();
    }
    // The first input has no row at sequence 5. A later barrier must not
    // let it hide that transaction by claiming a frontier of 6.
    let missing = handle.publish(old.root(), [9; 16], flush(6), TIMEOUT);
    handle
        .publish(old.root(), [10; 16], flush(3), TIMEOUT)
        .unwrap();
    let pending = handle.selected(TIMEOUT).unwrap();
    let create = CatalogEdit::CreateFamily("new".into());
    handle
        .publish(pending.root(), [11; 16], create, TIMEOUT)
        .unwrap();
    let commit = || CatalogEdit::CommitIntent([10; 16]);
    let stale = handle.publish(pending.root(), [12; 16], commit(), TIMEOUT);
    let fresh = handle.selected(TIMEOUT).unwrap();
    append_one(writer.as_ref(), 10);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let rotated = writer
        .rotate_selected(writer.selected_prefix().unwrap(), TIMEOUT)
        .unwrap()
        .unwrap();
    handle
        .publish(fresh.root(), [13; 16], commit(), TIMEOUT)
        .unwrap();

    // Assert
    assert!(matches!(missing, Err(MidgeError::Corruption(_))));
    assert!(matches!(stale, Err(MidgeError::WriteConflict(_))));
    assert_eq!(rotated.through, 12);
    assert_eq!(writer.selected_prefix(), Some(rotated));
    drop(writer);
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);
    assert_eq!(rows, [5, 8, 11]);
    assert_eq!(catalog.family_frontier(0).unwrap(), 3);
    assert_eq!(catalog.family_id("new"), Some(1));
    assert_eq!(catalog.tables().next().unwrap().1.id(), table);
}

#[test]
fn should_recover_committed_worker_outputs_after_retiring_the_flushed_segment() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let prefix = writer
        .rotate_selected(writer.selected_prefix().unwrap(), TIMEOUT)
        .unwrap()
        .unwrap();
    let wal = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let source = &wal.memtables[&0];
    let selected = handle.selected(TIMEOUT).unwrap();
    let factory =
        TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None).unwrap();
    let table = factory.flush(source, wal.through, &memory).unwrap().id();
    let edit = CatalogEdit::PrepareFlush {
        table,
        source: source.clone(),
        through: wal.through,
    };

    // Act
    handle
        .publish(selected.root(), [10; 16], edit, TIMEOUT)
        .unwrap();
    let pending = handle.selected(TIMEOUT).unwrap();
    assert!(pending.catalog().pending([10; 16]));
    assert_eq!(pending.catalog().tables().count(), 0);
    let commit = CatalogEdit::CommitIntent([10; 16]);
    handle
        .publish(pending.root(), [11; 16], commit, TIMEOUT)
        .unwrap();
    let live = handle.selected(TIMEOUT).unwrap();
    assert_eq!(live.catalog().family_frontier(0).unwrap(), 3);
    let factory = TableFactory::from_selection(&live, 0, 4096, CompressionPolicy::None).unwrap();
    let replacement = factory.flush(source, wal.through, &memory).unwrap().id();
    let output = factory
        .verify_output(&replacement.name(), memory.clone())
        .unwrap();
    let edit = CatalogEdit::PrepareCompaction {
        inputs: vec![table.table],
        level: 1,
        outputs: vec![output.clone()],
    };
    handle
        .publish(live.root(), [12; 16], edit, TIMEOUT)
        .unwrap();
    let compacting = handle.selected(TIMEOUT).unwrap();
    assert_eq!(compacting.catalog().tables().next().unwrap().1.id(), table);
    let commit = CatalogEdit::CommitIntent([12; 16]);
    handle
        .publish(compacting.root(), [13; 16], commit, TIMEOUT)
        .unwrap();
    let compacted = handle.selected(TIMEOUT).unwrap();
    let retired = handle
        .publish(
            compacted.root(),
            [14; 16],
            CatalogEdit::RetireCovered,
            TIMEOUT,
        )
        .unwrap();

    // Assert
    assert_eq!(writer.selected_prefix(), Some(prefix));
    assert_eq!(retired, CatalogOutcome::Retired(1));
    drop(writer);
    device.power_loss_with(|_| 0);
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap().retired, 1);
    let (catalog, rows) = recovered(&device);
    assert_eq!(rows, [] as [u64; 0]);
    assert!(catalog.retired(table.table));
    assert_eq!(catalog.tables().collect::<Vec<_>>(), [(1, &output)]);
    let fs = device.fs();
    let reader = output.open_local(&fs, memory.into()).unwrap();
    assert!(matches!(
        reader.get(b"key", 3, 0).unwrap(),
        KeyState::Value(_, 2, None, _)
    ));
}

#[test]
fn should_fence_both_handles_when_catalog_selection_fails() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (writer, handle) = journal(&device).into_writer_with_catalog(memory).unwrap();
    let before = handle.selected(TIMEOUT).unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let edit = CatalogEdit::CreateFamily("unpublished".into());
    let result = handle.publish(before.root(), [10; 16], edit, TIMEOUT);

    // Assert
    assert!(device.fired(fault));
    assert!(result.is_err());
    assert!(matches!(
        handle.selected(TIMEOUT),
        Err(MidgeError::Fenced(_))
    ));
    assert!(matches!(
        writer.sync_with_timeout(TIMEOUT),
        Err(MidgeError::Fenced(_))
    ));
    drop(writer);
    device.power_loss_with(|_| 0);
    assert_eq!(&local::read(&device.fs(), DATABASE).unwrap(), before.root());
}

#[test]
fn should_reopen_the_durable_cut_when_a_stopped_worker_has_an_outstanding_reader() {
    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let (journal, _) = local::open(fs.clone(), WRITER, &memory, TIMEOUT).unwrap();
    let (writer, handle) = journal.into_writer_with_catalog(memory.clone()).unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let original = handle.selected(TIMEOUT).unwrap();

    // Act
    drop(writer);
    let (next, recovered) = local::open(fs, [12; 16], &memory, TIMEOUT).unwrap();
    let (writer, _) = next.into_writer_with_catalog(memory).unwrap();

    // Assert
    assert!(matches!(
        handle.selected(TIMEOUT),
        Err(MidgeError::Fenced(_))
    ));
    assert_eq!(&recovered.root, original.root());
    assert_eq!(recovered.through, 3);
    assert!(writer.selected_prefix().unwrap().writer_epoch > original.root().epoch);
}

#[test]
fn should_refuse_a_catalog_edit_after_another_writer_takes_the_lease() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    let old = handle.selected(TIMEOUT).unwrap();
    let lease = FsLeaderStore::new(Arc::new(device.fs()), LeaseClock::default());
    lease
        .release_if_owner(&hex::encode(WRITER), old.root().epoch)
        .unwrap();
    let (journal, _) = local::open(Arc::new(device.fs()), [17; 16], &memory, TIMEOUT).unwrap();
    let (_writer, successor) = journal.into_writer_with_catalog(memory).unwrap();
    let current = successor.selected(TIMEOUT).unwrap();

    // Act
    let edit = CatalogEdit::CreateFamily("stale".into());
    let result = handle.publish(old.root(), [18; 16], edit, TIMEOUT);

    // Assert
    assert!(current.root().epoch > old.root().epoch);
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert!(matches!(
        writer.sync_with_timeout(TIMEOUT),
        Err(MidgeError::Fenced(_))
    ));
    assert_eq!(successor.selected(TIMEOUT).unwrap().root(), current.root());
    let create = CatalogEdit::CreateFamily("current".into());
    assert_eq!(
        successor
            .publish(current.root(), [19; 16], create, TIMEOUT)
            .unwrap(),
        CatalogOutcome::Created(1)
    );
    let selected = successor.selected(TIMEOUT).unwrap();
    assert_eq!(selected.catalog().family_id("stale"), None);
    assert_eq!(selected.catalog().family_id("current"), Some(1));
}
