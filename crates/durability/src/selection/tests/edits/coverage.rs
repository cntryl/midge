//! A flush check reads a sealed segment again only if it may still hold a row
//! of the flushed family that no table covers. Retirement of a covered segment
//! must not hold up the journal.
use super::super::{cache::append_family, Arc};
use super::{
    journal, local, recovered, CompressionPolicy, CrashDevice, Fault, FaultEffect, FaultError,
    FaultOp, ResourceBudget, SkipListMemtable,
};
#[cfg(feature = "failpoints")]
use crate::selection::namespace::NAMESPACE;
use crate::wal::traits::WalWriter;
use cntryl_midge_core::common::{MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT};
#[cfg(feature = "failpoints")]
use cntryl_midge_core::io::{Fs, FsPath, ReadFs};
use local::{CatalogEdit, CatalogHandle, CatalogOutcome, TableFactory};

/// Build, prepare and commit one flush of family 0 holding rows at `sequences`.
fn flush(
    handle: &CatalogHandle,
    memory: &ResourceBudget,
    sequences: &[u64],
    through: u64,
    ids: [u8; 2],
) -> MidgeResult<CatalogOutcome> {
    let source = Arc::new(SkipListMemtable::new());
    for &sequence in sequences {
        source.put_with_seq(b"key".to_vec(), Vec::new(), sequence, None)?;
    }
    let selected = handle.selected(TIMEOUT)?;
    let factory = TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None)?;
    let built = factory
        .flush(&source, through, memory)?
        .retain(source.clone())?;
    let prepare = CatalogEdit::PrepareFlush { built, through };
    handle.publish(selected.root(), [ids[0]; 16], prepare, TIMEOUT)?;
    let pending = handle.selected(TIMEOUT)?;
    let commit = CatalogEdit::CommitIntent([ids[0]; 16]);
    handle.publish(pending.root(), [ids[1]; 16], commit, TIMEOUT)
}

fn seal(writer: &dyn WalWriter) -> u64 {
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let prefix = writer.selected_prefix().unwrap();
    writer.rotate_selected(prefix, TIMEOUT).unwrap().unwrap();
    prefix.segment_id
}

#[test]
fn should_not_reread_covered_wal_segments_when_flushing_a_family_again() {
    // Arrange: the first segment stays retained for the second family.
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    let root = handle.selected(TIMEOUT).unwrap().root().clone();
    let create = CatalogEdit::CreateFamily("events".into());
    let CatalogOutcome::Created(other) = handle.publish(&root, [9; 16], create, TIMEOUT).unwrap()
    else {
        panic!("expected a family")
    };
    append_family(writer.as_ref(), other, 1).unwrap();
    append_family(writer.as_ref(), 0, 4).unwrap();
    let shared = seal(writer.as_ref());
    flush(&handle, &memory, &[5], 6, [10, 11]).unwrap();
    append_family(writer.as_ref(), 0, 7).unwrap();
    seal(writer.as_ref());
    let reread = device.inject(Fault {
        op: FaultOp::Read,
        path: local::segment_path(shared).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let second = flush(&handle, &memory, &[8], 9, [12, 13]);

    // Assert
    assert!(!device.fired(reread), "a covered segment was read again");
    assert_eq!(second.unwrap(), CatalogOutcome::Published);
    drop(writer);
    device.disarm_faults();
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);
    assert_eq!(catalog.family_frontier(0).unwrap(), 9);
    assert_eq!(rows, [2]);
}

#[test]
fn should_refuse_a_flush_that_omits_a_row_when_its_segment_was_already_checked() {
    // Arrange: one sealed segment holds rows on both sides of the first cut.
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (writer, handle) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_family(writer.as_ref(), 0, 1).unwrap();
    append_family(writer.as_ref(), 0, 4).unwrap();
    seal(writer.as_ref());
    flush(&handle, &memory, &[2], 3, [10, 11]).unwrap();

    // Act: the second source lacks the row at sequence 5.
    let omitted = flush(&handle, &memory, &[2], 6, [12, 13]);

    // Assert
    assert!(omitted.is_err());
    let selected = handle.selected(TIMEOUT).unwrap();
    assert_eq!(selected.catalog().family_frontier(0).unwrap(), 3);
    drop(selected);
    drop(writer);
    device.power_loss_with(|_| 0);
    assert_eq!(recovered(&device).1, [5]);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_commit_while_retired_segment_verification_is_held() {
    const CHECK: &str = "midge::wal::before_retired_segment_verify";
    // Both bound only a hang: a healthy commit returns at once.
    const WATCHDOG: std::time::Duration = std::time::Duration::from_secs(30);
    const COMMIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (entered, held) = crossbeam::channel::unbounded();
    let (release, resume) = crossbeam::channel::unbounded::<()>();
    fail::cfg_callback(CHECK, move || {
        entered.send(()).unwrap_or(());
        resume.recv_timeout(WATCHDOG).unwrap_or(());
    })
    .unwrap();
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let (committed, retired) = gate.run(|| {
        let (writer, handle) = journal(&device)
            .into_writer_with_catalog(memory.clone())
            .unwrap();
        append_family(writer.as_ref(), 0, 1).unwrap();
        let retired = local::segment_path(seal(writer.as_ref()));
        flush(&handle, &memory, &[2], 3, [10, 11]).unwrap();

        // Act
        held.recv_timeout(WATCHDOG).unwrap();
        let committed = std::thread::scope(|threads| {
            let (done, commit) = crossbeam::channel::bounded(1);
            let writer = &writer;
            threads.spawn(move || {
                append_family(writer.as_ref(), 0, 4).unwrap();
                done.send(writer.sync_with_timeout(TIMEOUT)).unwrap_or(());
            });
            let committed = commit.recv_timeout(COMMIT_LIMIT).is_ok();
            release.send(()).unwrap();
            committed
        });
        drop(writer);
        (committed, retired)
    });
    fail::remove(CHECK);

    // Assert: a clean shutdown still removes the covered segment.
    assert!(committed, "a commit queued behind retired segment hashing");
    assert!(!device.fs().exists(&FsPath::new(retired.0)).unwrap());
    device.power_loss_with(|_| 0);
    assert_eq!(recovered(&device).1, [5]);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_check_a_retired_segment_once_when_its_removal_is_refused() {
    const CHECK: &str = "midge::wal::before_retired_segment_verify";
    // Bounds only a hang. Removal follows within one retry interval.
    const WATCHDOG: std::time::Duration = std::time::Duration::from_secs(30);

    // Arrange: the namespace record disappears during the first check, so the
    // journal may not remove anything.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (namespace, moved) = (FsPath::new(NAMESPACE), FsPath::new("moved"));
    let (entered, checks) = crossbeam::channel::unbounded();
    let fs = device.fs();
    let (from, to) = (namespace.clone(), moved.clone());
    fail::cfg_callback(CHECK, move || {
        if fs.exists(&from).unwrap_or(false) {
            fs.rename_atomic(&from, &to).unwrap();
        }
        entered.send(()).unwrap_or(());
    })
    .unwrap();
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let (repeated, removed) = gate.run(|| {
        let (writer, handle) = journal(&device)
            .into_writer_with_catalog(memory.clone())
            .unwrap();
        append_family(writer.as_ref(), 0, 1).unwrap();
        let retired = FsPath::new(local::segment_path(seal(writer.as_ref())).0);
        flush(&handle, &memory, &[2], 3, [10, 11]).unwrap();
        checks.recv_timeout(WATCHDOG).unwrap();

        // Act
        let repeated = checks
            .recv_timeout(std::time::Duration::from_millis(500))
            .is_ok();
        fail::remove(CHECK);
        device.fs().rename_atomic(&moved, &namespace).unwrap();
        let deadline = std::time::Instant::now() + WATCHDOG;
        while device.fs().exists(&retired).unwrap() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        (repeated, !device.fs().exists(&retired).unwrap())
    });

    // Assert: the finished check is kept, and the removal is still retried.
    assert!(!repeated, "hashed the same segment again without a pause");
    assert!(removed, "the retired segment was never removed");
}
