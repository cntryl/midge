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
fn should_check_each_hot_key_version_once_when_verifying_local_flush_coverage() {
    use crate::selection::table::POINT_WORK;

    // Arrange
    let check = |versions| {
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(4 * 1024 * 1024);
        let mut journal = journal(&device);
        journal.reserve([19; 16], versions + 2, 0).unwrap();
        journal
            .append(
                super::batch(1, versions),
                (2..versions + 2).map(|seq| Ok([super::row(seq)])),
            )
            .unwrap();
        journal.sync_group([21; 16]).unwrap();
        let source = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
        let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None).unwrap();
        let proof = factory
            .flush(&source.memtables[&0], versions + 2, &memory)
            .unwrap();
        POINT_WORK.set(0);
        journal.prepare_flush([20; 16], proof).unwrap();
        POINT_WORK.get()
    };

    // Act
    let (short, long) = (check(512), check(1024));

    // Assert: one indexed row and one exact lookup for each version.
    assert_eq!((short, long), (1024, 2048));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_allow_wal_progress_when_flush_coverage_is_paused() {
    assert_flush_crosses_wal_check(3, false);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_refuse_a_flush_when_a_later_append_overlaps_its_captured_cut() {
    assert_flush_crosses_wal_check(6, false);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_publish_a_flush_when_the_optional_wal_index_cannot_fit() {
    assert_flush_crosses_wal_check(3, true);
}

#[cfg(feature = "failpoints")]
fn assert_flush_crosses_wal_check(through: u64, constrain_index: bool) {
    const CHECK: &str = "midge::selection::before_flush_wal_check";
    const WATCHDOG: Duration = Duration::from_secs(5);

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let original = handle.selected(TIMEOUT).unwrap();
    let replay = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let source = replay.memtables[&0].clone();
    let factory =
        TableFactory::from_selection(&original, 0, 4096, CompressionPolicy::None).unwrap();
    let built = factory
        .flush(&source, through, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let (entered, checking) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    let (hold, charge) = crossbeam::channel::bounded(1);
    let flush_budget = ResourceBudget::new(memory.limit());
    let checked_budget = flush_budget.clone();
    fail::cfg_callback(CHECK, move || {
        if constrain_index {
            hold.send(
                checked_budget
                    .reserve(checked_budget.limit() - 128, "flush index test pressure")
                    .unwrap(),
            )
            .unwrap();
        }
        entered.send(()).unwrap();
        resume.recv_timeout(WATCHDOG).unwrap();
    })
    .unwrap();

    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let (appended, synced, selected) = std::thread::scope(|threads| {
        let prepare = threads.spawn(|| {
            gate.run(|| {
                handle.publish_with_flush_budget(
                    original.root(),
                    [10; 16],
                    CatalogEdit::PrepareFlush { built, through },
                    TIMEOUT,
                    &flush_budget,
                )
            })
        });
        checking.recv_timeout(WATCHDOG).unwrap();
        let pressure = constrain_index.then(|| charge.recv_timeout(WATCHDOG).unwrap());
        let (append_done, append) = crossbeam::channel::bounded(1);
        let (sync_done, sync) = crossbeam::channel::bounded(1);
        let writer = &writer;
        threads.spawn(move || {
            append_one(writer.as_ref(), 4);
            append_done.send(()).unwrap_or(());
            writer.sync_with_timeout(TIMEOUT).unwrap();
            writer
                .rotate_selected(writer.selected_prefix().unwrap(), TIMEOUT)
                .unwrap()
                .unwrap();
            sync_done.send(()).unwrap_or(());
        });
        let appended = append.recv_timeout(Duration::from_secs(1)).is_ok();
        let synced = appended && sync.recv_timeout(Duration::from_secs(1)).is_ok();
        release.send(()).unwrap();
        let selected = prepare.join().unwrap();
        drop(pressure);
        (appended, synced, selected)
    });
    fail::remove(CHECK);

    // Assert
    assert!(appended, "WAL append queued behind flush verification");
    assert!(
        synced,
        "WAL sync or rotation queued behind flush verification"
    );
    assert_checked_flush_recovers(&device, writer, &handle, through, selected);
}

#[cfg(feature = "failpoints")]
fn assert_checked_flush_recovers(
    device: &CrashDevice,
    writer: Box<dyn crate::wal::traits::WalWriter>,
    handle: &local::CatalogHandle,
    through: u64,
    selected: Result<CatalogOutcome, MidgeError>,
) {
    if through == 3 {
        assert_eq!(selected.unwrap(), CatalogOutcome::Published);
    } else {
        assert!(matches!(selected, Err(MidgeError::WriteConflict(_))));
    }
    let pending = handle.selected(TIMEOUT).unwrap();
    assert_eq!(pending.catalog().pending([10; 16]), through == 3);
    if through == 3 {
        handle
            .publish(
                pending.root(),
                [11; 16],
                CatalogEdit::CommitIntent([10; 16]),
                TIMEOUT,
            )
            .unwrap();
    }
    drop(writer);
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(device);
    if through == 3 {
        assert_eq!(catalog.family_frontier(0).unwrap(), 3);
        assert_eq!(rows, [5]);
    } else {
        assert_eq!(catalog.family_frontier(0).unwrap(), 0);
        assert_eq!(rows, [2, 5]);
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_commit_while_flush_output_verification_is_held() {
    const CHECK: &str = "midge::selection::before_table_content_check";
    // Both bound only a hang: a healthy commit returns at once.
    const WATCHDOG: Duration = Duration::from_secs(30);
    const COMMIT_LIMIT: Duration = Duration::from_secs(10);

    // Arrange: hold only a content check that the journal thread runs.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let original = handle.selected(TIMEOUT).unwrap();
    let replay = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let source = replay.memtables[&0].clone();
    let factory =
        TableFactory::from_selection(&original, 0, 4096, CompressionPolicy::None).unwrap();
    let built = factory
        .flush(&source, 3, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let (entered, held) = crossbeam::channel::unbounded();
    let (release, resume) = crossbeam::channel::unbounded::<()>();
    fail::cfg_callback(CHECK, move || {
        if std::thread::current().name() == Some("midge-journal") {
            entered.send(()).unwrap_or(());
            resume.recv_timeout(WATCHDOG).unwrap_or(());
        }
    })
    .unwrap();

    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let (committed, flushed) = std::thread::scope(|threads| {
        let (flush_done, flush) = crossbeam::channel::bounded(1);
        let (handle, root) = (&handle, original.root());
        threads.spawn(move || {
            gate.run(|| {
                let edit = CatalogEdit::PrepareFlush { built, through: 3 };
                handle.publish(root, [10; 16], edit, TIMEOUT).unwrap();
                let pending = handle.selected(TIMEOUT).unwrap();
                let commit = CatalogEdit::CommitIntent([10; 16]);
                let result = handle.publish(pending.root(), [11; 16], commit, TIMEOUT);
                flush_done.send(result.unwrap()).unwrap();
            });
        });
        // Either the journal is held in a check or the flush has finished.
        let early = crossbeam::channel::select! {
            recv(held) -> _ => None,
            recv(flush) -> outcome => Some(outcome.unwrap()),
        };
        let (sync_done, sync) = crossbeam::channel::bounded(1);
        let writer = &writer;
        threads.spawn(move || {
            append_one(writer.as_ref(), 4);
            sync_done
                .send(writer.sync_with_timeout(TIMEOUT))
                .unwrap_or(());
        });
        let committed = sync.recv_timeout(COMMIT_LIMIT).is_ok();
        release.send(()).unwrap();
        release.send(()).unwrap();
        (committed, early.unwrap_or_else(|| flush.recv().unwrap()))
    });
    fail::remove(CHECK);

    // Assert
    assert!(
        committed,
        "a commit queued behind flush output verification"
    );
    assert_eq!(flushed, CatalogOutcome::Published);
    drop(writer);
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);
    assert_eq!(catalog.family_frontier(0).unwrap(), 3);
    assert_eq!(rows, [5]);
}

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
    let built = factory
        .flush(source, wal.through, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let table = built.table().id();
    let flush = |through| CatalogEdit::PrepareFlush {
        built: built.clone(),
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
fn should_leave_later_buffered_rows_unselected_when_a_flush_is_published() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let original = handle.selected(TIMEOUT).unwrap();
    let prefix = writer.selected_prefix().unwrap();
    let replay = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let source = replay.memtables[&0].clone();
    let factory =
        TableFactory::from_selection(&original, 0, 4096, CompressionPolicy::None).unwrap();
    let built = factory
        .flush(&source, replay.through, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let table = built.table().id();
    let flush = |through| CatalogEdit::PrepareFlush {
        built: built.clone(),
        through,
    };

    // Act
    append_one(writer.as_ref(), 4);
    append_one(writer.as_ref(), 7);
    let overlap = handle.publish(original.root(), [9; 16], flush(6), TIMEOUT);
    handle
        .publish(original.root(), [10; 16], flush(3), TIMEOUT)
        .unwrap();
    let pending = handle.selected(TIMEOUT).unwrap();
    append_one(writer.as_ref(), 10);
    handle
        .publish(
            pending.root(),
            [11; 16],
            CatalogEdit::CommitIntent([10; 16]),
            TIMEOUT,
        )
        .unwrap();
    let committed = handle.selected(TIMEOUT).unwrap();
    let (installed, before) = recovered(&device);
    let durable = writer.selected_prefix();
    writer.sync_with_timeout(TIMEOUT).unwrap();
    drop(writer);
    device.power_loss_with(|_| 0);
    let (_, after) = recovered(&device);

    // Assert
    assert!(matches!(overlap, Err(MidgeError::Busy(_))));
    assert_eq!(installed.family_frontier(0).unwrap(), 3);
    assert_eq!(installed.tables().next().unwrap().1.id(), table);
    assert_eq!(durable, Some(prefix));
    assert_eq!(pending.root().active, original.root().active);
    assert_eq!(committed.root().active, original.root().active);
    assert_eq!(before.len(), 0);
    assert_eq!(after, [5, 8, 11]);
}

#[test]
fn should_reclaim_only_exact_retired_wal_files_when_the_last_backup_cut_is_released() {
    use cntryl_midge_core::io::{Fs, OpenMode, OpenOptions, ReadFs};

    for replaced in [true, false] {
        // Arrange
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(2 * 1024 * 1024);
        let (writer, handle) = journal(&device)
            .into_writer_with_catalog(memory.clone())
            .unwrap();
        append_one(writer.as_ref(), 1);
        writer.sync_with_timeout(TIMEOUT).unwrap();
        let captured = handle.selected(TIMEOUT).unwrap();
        let retired = captured.root().active.unwrap();
        let path = local::segment_path(retired.segment);
        writer
            .rotate_selected(writer.selected_prefix().unwrap(), TIMEOUT)
            .unwrap()
            .unwrap();
        let wal = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
        let source = &wal.memtables[&0];
        let selected = handle.selected(TIMEOUT).unwrap();
        let factory =
            TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None).unwrap();
        let built = factory
            .flush(source, wal.through, &memory)
            .unwrap()
            .retain(source.clone())
            .unwrap();
        handle
            .publish(
                selected.root(),
                [10; 16],
                CatalogEdit::PrepareFlush {
                    built: built.clone(),
                    through: wal.through,
                },
                TIMEOUT,
            )
            .unwrap();
        drop(selected);
        let pending = handle.selected(TIMEOUT).unwrap();

        // Act
        handle
            .publish(
                pending.root(),
                [11; 16],
                CatalogEdit::CommitIntent([10; 16]),
                TIMEOUT,
            )
            .unwrap();
        drop(pending);
        assert_eq!(
            handle.selected(TIMEOUT).unwrap().root().retired,
            retired.segment
        );
        let destination = CrashDevice::new();
        let backup = captured.backup(&destination.fs(), [13; 16]).unwrap();
        assert_eq!(backup.through, wal.through);
        if replaced {
            let fs = device.fs();
            let mut file = fs
                .open(
                    &path,
                    OpenOptions {
                        mode: OpenMode::ReadWrite,
                        create: false,
                        create_new: false,
                        truncate: false,
                    },
                )
                .unwrap();
            file.write_at(0, bytes::Bytes::from_static(b"foreign"))
                .unwrap();
            assert_eq!(fs.metadata(&path).unwrap().len, retired.end);
        }
        drop(captured);
        drop(writer);

        // Assert
        assert_eq!(device.fs().exists(&path).unwrap(), replaced);
        assert_eq!(recovered(&device).1, [] as [u64; 0]);
    }
}

#[test]
fn should_recover_committed_worker_outputs_after_retiring_the_flushed_segment() {
    use cntryl_midge_core::io::ReadFs;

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
    let built = factory
        .flush(source, wal.through, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let table = built.table().id();
    let edit = CatalogEdit::PrepareFlush {
        built: built.clone(),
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
    append_one(writer.as_ref(), 4);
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
    assert_eq!(compacting.root().active, live.root().active);
    assert_eq!(compacted.root().active, live.root().active);
    let retired_path = cntryl_midge_core::io::FsPath::new(table.name());
    assert!(device.fs().exists(&retired_path).unwrap());
    drop((selected, pending, live, compacting));
    assert_eq!(writer.selected_prefix(), Some(prefix));
    assert_eq!(recovered(&device).1, [] as [u64; 0]);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let synced = handle.selected(TIMEOUT).unwrap();
    let retired = handle
        .publish(synced.root(), [14; 16], CatalogEdit::RetireCovered, TIMEOUT)
        .unwrap();

    // Assert
    assert_eq!(writer.selected_prefix().unwrap().through, 6);
    assert_eq!(retired, CatalogOutcome::Retired(1));
    assert!(!device.fs().exists(&retired_path).unwrap());
    drop(writer);
    device.power_loss_with(|_| 0);
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap().retired, 1);
    let (catalog, rows) = recovered(&device);
    assert_eq!(rows, [5]);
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
fn should_keep_inherited_inputs_when_a_predecessor_backup_outlives_its_writer() {
    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (journal, _) = local::open(fs.clone(), WRITER, &memory, TIMEOUT).unwrap();
    let (writer, handle) = journal.into_writer_with_catalog(memory.clone()).unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let selected = handle.selected(TIMEOUT).unwrap();
    let database = selected.root().database;
    let wal = local::recover_memtables(&device.fs(), database, &memory).unwrap();
    let source = &wal.memtables[&0];
    let factory =
        TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None).unwrap();
    let built = factory
        .flush(source, wal.through, &memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let table = built.table().id();
    let edit = CatalogEdit::PrepareFlush {
        built: built.clone(),
        through: wal.through,
    };
    handle
        .publish(selected.root(), [10; 16], edit, TIMEOUT)
        .unwrap();
    let pending = handle.selected(TIMEOUT).unwrap();
    handle
        .publish(
            pending.root(),
            [11; 16],
            CatalogEdit::CommitIntent([10; 16]),
            TIMEOUT,
        )
        .unwrap();
    let old_cut = handle.selected(TIMEOUT).unwrap();
    drop(writer);

    // Act
    let (next, _) = local::open(fs, [12; 16], &memory, TIMEOUT).unwrap();
    let (_successor, handle) = next.into_writer_with_catalog(memory.clone()).unwrap();
    let installed = handle.selected(TIMEOUT).unwrap();
    let factory =
        TableFactory::from_selection(&installed, 0, 4096, CompressionPolicy::None).unwrap();
    let replacement = factory.flush(source, wal.through, &memory).unwrap().id();
    let output = factory
        .verify_output(&replacement.name(), memory.clone())
        .unwrap();
    let edit = CatalogEdit::PrepareCompaction {
        inputs: vec![table.table],
        level: 1,
        outputs: vec![output],
    };
    handle
        .publish(installed.root(), [13; 16], edit, TIMEOUT)
        .unwrap();
    let prepared = handle.selected(TIMEOUT).unwrap();
    handle
        .publish(
            prepared.root(),
            [14; 16],
            CatalogEdit::CommitIntent([13; 16]),
            TIMEOUT,
        )
        .unwrap();
    drop((installed, prepared));
    assert!(handle
        .selected(TIMEOUT)
        .unwrap()
        .catalog()
        .retired(table.table));

    // Assert
    let backup = CrashDevice::new();
    old_cut.backup(&backup.fs(), [15; 16]).unwrap();
    let restored = CrashDevice::new();
    let root = local::restore(&backup.fs(), &restored.fs(), database, [16; 16]).unwrap();
    let catalog = local::Catalog::read(&restored.fs(), &root).unwrap();
    let (_, input) = catalog.tables().next().unwrap();
    assert_eq!(input.id(), table);
    let restored_fs = restored.fs();
    let reader = input.open_local(&restored_fs, memory.into()).unwrap();
    assert!(matches!(
        reader.get(b"key", 3, 0).unwrap(),
        KeyState::Value(_, 2, None, _)
    ));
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
fn should_withhold_the_sync_receipt_when_the_lease_is_lost_either_side_of_root() {
    // Arrange
    for after_selection in [false, true] {
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(1024 * 1024);
        let (writer, handle) = journal(&device).into_writer_with_catalog(memory).unwrap();
        let fs = Arc::new(device.fs());
        let before = local::read(fs.as_ref(), DATABASE).unwrap();
        append_one(writer.as_ref(), 1);
        let lease = FsLeaderStore::new(fs.clone(), LeaseClock::default());
        let epoch = before.epoch;
        let generation = before.generation;
        writer.set_write_authority(Some(Arc::new(move |check: &mut dyn FnMut()| {
            if !after_selection || local::read(fs.as_ref(), DATABASE)?.generation != generation {
                lease.release_if_owner(&hex::encode(WRITER), epoch)?;
                return Err(MidgeError::Fenced("lease released during sync".into()));
            }
            check();
            Ok(())
        })));

        // Act
        let result = writer.sync_with_timeout(TIMEOUT);
        let later = handle.selected(TIMEOUT);
        drop(writer);
        device.power_loss_with(|_| 0);
        let (_, rows) = recovered(&device);
        let persisted = local::read(&device.fs(), DATABASE).unwrap();

        // Assert
        assert!(matches!(later, Err(MidgeError::Fenced(_))));
        if after_selection {
            assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
            assert_eq!(rows, [2]);
            assert_eq!(persisted.generation, before.generation + 1);
        } else {
            assert!(matches!(result, Err(MidgeError::Fenced(_))));
            assert_eq!(rows.len(), 0);
            assert_eq!(persisted, before);
        }
    }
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

#[test]
fn should_rotate_a_selected_wal_prefix_without_syncing_it_again() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (writer, _) = journal(&device).into_writer_with_catalog(memory).unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let selected = writer.selected_prefix().unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(selected.segment_id).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let rotated = writer.rotate_selected(selected, TIMEOUT).unwrap();
    drop(writer);
    device.power_loss_with(|_| 0);
    let mut rows = Vec::new();
    let root = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record.seq);
        Ok(())
    })
    .unwrap();

    // Assert
    assert!(!device.fired(fault));
    let successor = rotated.unwrap();
    assert_eq!(successor.through, selected.through);
    assert_eq!(root.active.unwrap().segment, successor.segment_id);
    assert_eq!(rows, [2]);
}

#[test]
fn should_name_the_blocking_family_when_the_sealed_history_fills() {
    // Arrange: family 0 pins the first segment. Family 1 has nothing to flush.
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(64 * 1024 * 1024);
    let mut log = journal(&device);
    log.create_family("idle", [9; 16]).unwrap();
    log.reserve([20; 16], 1 << 20, 1 << 10).unwrap();
    let (writer, handle) = log.into_writer_with_catalog(memory.clone()).unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let initial = writer.history_pressure();

    // Act
    let refused = loop {
        let rotated = writer.rotate_selected(writer.selected_prefix().unwrap(), TIMEOUT);
        if let Err(error) = rotated.unwrap() {
            break error;
        }
    };
    let full = writer.history_pressure();
    append_one(writer.as_ref(), 1 << 19);
    let accepted = writer.sync_with_timeout(TIMEOUT);

    // Assert
    assert!(!initial.flush && !initial.full, "{initial:?}");
    assert!(matches!(refused, MidgeError::Busy(_)), "{refused}");
    assert!(full.flush && full.full, "{full:?}");
    accepted.unwrap();
    drop(handle);
}

/// Replaces the single live table with an equal one at the next level.
fn replace_table(
    handle: &local::CatalogHandle,
    memory: &ResourceBudget,
    live: &mut crate::selection::table::TableId,
    round: u32,
) -> cntryl_midge_core::common::MidgeResult<()> {
    let id = |step: u8| {
        let mut id = [step; 16];
        id[..4].copy_from_slice(&round.to_le_bytes());
        id
    };
    let installed = handle.selected(TIMEOUT)?;
    let factory = TableFactory::from_selection(&installed, 0, 4096, CompressionPolicy::None)?;
    let output = factory.flush(&super::frozen(), 3, memory)?.id();
    let edit = CatalogEdit::PrepareCompaction {
        inputs: vec![live.table],
        level: round,
        outputs: vec![factory.verify_output(&output.name(), memory.clone())?],
    };
    handle.publish(installed.root(), id(1), edit, TIMEOUT)?;
    drop(installed);
    let prepared = handle.selected(TIMEOUT)?;
    let commit = CatalogEdit::CommitIntent(id(1));
    handle.publish(prepared.root(), id(2), commit, TIMEOUT)?;
    *live = output;
    Ok(())
}

/// The entries of deleted tables must not use up the memory that a catalog
/// edit needs. A table that a reader still holds keeps its file and entry.
#[test]
fn should_keep_publishing_when_cumulative_retired_tables_exceed_the_control_budget() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut log = super::pending(&device);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    log.rotate([13; 16]).unwrap();
    let mut live = crate::selection::table::TableId {
        database: DATABASE,
        table: [11; 16],
        family: 0,
    };
    let (writer, handle) = log.into_writer_with_catalog(memory.clone()).unwrap();
    replace_table(&handle, &memory, &mut live, 1).unwrap();
    let pinned = live;
    let reader = Arc::new(std::collections::HashSet::from([pinned.name()]));
    let selected = handle.selected(TIMEOUT).unwrap();
    selected.protect_view(&reader).unwrap();
    drop(selected);

    // Act
    for round in 2..=400 {
        replace_table(&handle, &memory, &mut live, round)
            .unwrap_or_else(|error| panic!("replacement {round}: {error}"));
    }
    let held = handle.selected(TIMEOUT).unwrap();
    let held = (
        held.catalog().retired(pinned.table),
        device.files().contains_key(&pinned.name()),
    );
    drop(reader);
    replace_table(&handle, &memory, &mut live, 401).unwrap();
    replace_table(&handle, &memory, &mut live, 402).unwrap();

    // Assert
    assert_eq!(held, (true, true));
    let selected = handle.selected(TIMEOUT).unwrap();
    assert!(!selected.catalog().retired(pinned.table));
    assert_eq!(selected.catalog().tables().count(), 1);
    drop((selected, writer));
    assert!(!device.files().contains_key(&pinned.name()));
    let (catalog, _) = recovered(&device);
    assert_eq!(catalog.tables().next().unwrap().1.id(), live);
}
