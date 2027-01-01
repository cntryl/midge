//! A reopened writer owns the files that an earlier writer left behind.
use super::super::{cache::append_one, wal::journal, Arc};
use super::worker::replace_table;
use super::{
    local, pending, recovered, CompressionPolicy, CrashDevice, Fault, FaultEffect, FaultError,
    FaultOp, Fs, Identity, ResourceBudget, DATABASE,
};
use crate::selection::{table::TableId, RecoveredWal};
use crate::wal::WalWriter;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT;
use local::{CatalogEdit, CatalogHandle, TableFactory};

const FIRST_TABLE: TableId = TableId {
    database: DATABASE,
    table: [11; 16],
    family: 0,
};

type Opened = (Box<dyn WalWriter>, CatalogHandle, RecoveredWal);

fn reopen(device: &CrashDevice, owner: Identity, memory: &ResourceBudget) -> Opened {
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let (journal, rows) = local::open(fs, owner, memory, TIMEOUT).unwrap();
    let (writer, handle) = journal.into_writer_with_catalog(memory.clone()).unwrap();
    (writer, handle, rows)
}

/// A closed database with one SST and no WAL rows.
fn with_one_table(memory: &ResourceBudget) -> CrashDevice {
    let device = CrashDevice::new();
    let mut log = pending(&device);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    log.rotate([13; 16]).unwrap();
    drop(log.into_writer_with_catalog(memory.clone()).unwrap());
    device
}

fn names(device: &CrashDevice, matches: impl Fn(&str) -> bool) -> Vec<String> {
    let mut names: Vec<String> = device.files().into_keys().collect();
    names.retain(|name| matches(name));
    names
}

fn tables(device: &CrashDevice) -> Vec<String> {
    let suffix = FIRST_TABLE.name();
    let suffix = suffix.rsplit_once('.').unwrap().1;
    names(device, |name| name.ends_with(suffix))
}

fn metadata(device: &CrashDevice) -> Vec<String> {
    names(device, |name| {
        ["MANIFEST-", "INTENTS-", "HISTORY-"]
            .iter()
            .any(|kind| name.starts_with(kind))
    })
}

#[test]
fn should_delete_replaced_ssts_when_a_reopened_writer_compacts_them() {
    // Arrange
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let device = with_one_table(&memory);
    let (writer, handle, _) = reopen(&device, [21; 16], &memory);
    let mut live = FIRST_TABLE;

    // Act
    replace_table(&handle, &memory, &mut live, 1).unwrap();
    drop(writer);

    // Assert
    assert_eq!(tables(&device), [live.name()]);
    device.power_loss_with(|_| 0);
    let (catalog, _) = recovered(&device);
    assert_eq!(catalog.tables().next().unwrap().1.id(), live);
}

#[test]
fn should_remove_inherited_wal_segments_when_a_reopened_writer_flushes_them() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let (writer, _) = journal(&device)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let inherited = local::segment_path(writer.selected_prefix().unwrap().segment_id);
    drop(writer);
    let (writer, handle, rows) = reopen(&device, [21; 16], &memory);
    let before = device.files().contains_key(&inherited.0);

    // Act
    flush(&handle, &rows, &memory);
    drop(writer);

    // Assert
    assert!(before);
    assert!(!device.files().contains_key(&inherited.0));
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);
    assert_eq!(rows, [] as [u64; 0]);
    assert_eq!(catalog.family_frontier(0).unwrap(), 3);
}

fn flush(handle: &CatalogHandle, rows: &RecoveredWal, memory: &ResourceBudget) {
    let source = &rows.memtables[&0];
    let selected = handle.selected(TIMEOUT).unwrap();
    let factory =
        TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None).unwrap();
    let built = factory
        .flush(source, rows.through, memory)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let edit = CatalogEdit::PrepareFlush {
        built,
        through: rows.through,
    };
    handle
        .publish(selected.root(), [30; 16], edit, TIMEOUT)
        .unwrap();
    let prepared = handle.selected(TIMEOUT).unwrap();
    let commit = CatalogEdit::CommitIntent([30; 16]);
    handle
        .publish(prepared.root(), [31; 16], commit, TIMEOUT)
        .unwrap();
}

#[test]
fn should_remove_inherited_metadata_when_a_reopened_writer_publishes() {
    // Arrange
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let device = with_one_table(&memory);
    let mut live = FIRST_TABLE;

    // Act
    for round in 1..=3_u8 {
        let (writer, handle, _) = reopen(&device, [20 + round; 16], &memory);
        replace_table(&handle, &memory, &mut live, u32::from(round)).unwrap();
        drop(writer);
    }

    // Assert: one manifest, one intent set and the selected history chain.
    let root = local::read(&device.fs(), DATABASE).unwrap();
    let pages = crate::selection::history::page_references(&device.fs(), &root).unwrap();
    assert_eq!(metadata(&device).len(), 2 + pages.len());
    device.power_loss_with(|_| 0);
    assert_eq!(recovered(&device).0.tables().count(), 1);
}

#[test]
fn should_remove_metadata_replaced_at_startup_when_a_prepared_flush_is_settled() {
    // Arrange: the earlier writer stopped between preparing and committing.
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    drop(pending(&device));
    let prepared = local::read(&device.fs(), DATABASE).unwrap();
    let old = [&prepared.manifest, &prepared.intents]
        .map(|reference| local::metadata_path(reference).unwrap().0);
    let before = metadata(&device);

    // Act
    let (writer, _handle, _) = reopen(&device, [21; 16], &memory);
    drop(writer);

    // Assert
    assert!(old.iter().all(|name| before.contains(name)));
    let after = metadata(&device);
    assert!(!old.iter().any(|name| after.contains(name)), "{after:?}");
    device.power_loss_with(|_| 0);
    let (catalog, _) = recovered(&device);
    assert!(!catalog.pending([10; 16]));
    assert_eq!(catalog.tables().next().unwrap().1.id(), FIRST_TABLE);
}

#[test]
fn should_remove_every_replaced_metadata_file_when_startup_leaves_a_long_backlog() {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let mut log = journal(&device);
    for id in 0..20_u8 {
        log.create_family(&format!("family-{id}"), [30 + id; 16])
            .unwrap();
    }
    let before = metadata(&device).len();

    // Act
    drop(log.into_writer_with_catalog(memory).unwrap());

    // Assert
    assert!(before >= 40, "{before}");
    assert_eq!(metadata(&device).len(), 2);
    assert_eq!(recovered(&device).0.tables().count(), 0);
}

#[test]
fn should_delete_a_replaced_sst_on_the_next_open_when_the_writer_stopped_before_removal() {
    // Arrange: a reader still holds the input when its writer closes.
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let device = with_one_table(&memory);
    let (writer, handle, _) = reopen(&device, [21; 16], &memory);
    let reader = handle.selected(TIMEOUT).unwrap();
    let mut live = FIRST_TABLE;
    replace_table(&handle, &memory, &mut live, 1).unwrap();
    drop(writer);
    device.power_loss_with(|_| 0);
    drop(reader);
    let left = tables(&device).len();

    // Act
    let (writer, _handle, _) = reopen(&device, [22; 16], &memory);
    drop(writer);

    // Assert
    assert_eq!(left, 2);
    assert_eq!(tables(&device), [live.name()]);
    assert_eq!(recovered(&device).0.tables().count(), 1);
}

#[test]
fn should_fail_a_predecessor_backup_when_its_successor_deleted_the_inputs() {
    // Arrange: the successor cannot see the predecessor's pins.
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let device = with_one_table(&memory);
    let (writer, handle, _) = reopen(&device, [21; 16], &memory);
    let cut = handle.selected(TIMEOUT).unwrap();
    drop(writer);

    // Act
    let (writer, handle, _) = reopen(&device, [22; 16], &memory);
    let mut live = FIRST_TABLE;
    replace_table(&handle, &memory, &mut live, 1).unwrap();
    drop(writer);
    let backup = CrashDevice::new();
    let copied = cut.backup(&backup.fs(), [15; 16]);

    // Assert: it fails closed, and nothing can be restored from it.
    assert!(copied.is_err());
    let restored = CrashDevice::new();
    assert!(local::restore(&backup.fs(), &restored.fs(), DATABASE, [16; 16]).is_err());
    assert_eq!(recovered(&device).0.tables().count(), 1);
}

#[test]
fn should_keep_inherited_files_when_the_writer_stops_before_replacing_its_root() {
    // Arrange
    let memory = ResourceBudget::new(2 * 1024 * 1024);
    let device = with_one_table(&memory);
    let (writer, handle, _) = reopen(&device, [21; 16], &memory);
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 2, // The prepare succeeds and the commit does not.
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let mut live = FIRST_TABLE;
    let replaced = replace_table(&handle, &memory, &mut live, 1);
    drop(writer);
    device.power_loss_with(|_| 0);

    // Assert
    assert!(device.fired(fault));
    assert!(replaced.is_err());
    assert!(tables(&device).contains(&FIRST_TABLE.name()));
    let (catalog, _) = recovered(&device);
    assert_eq!(catalog.tables().next().unwrap().1.id(), FIRST_TABLE);
}

/// Hashing a replaced SST reads all of it. Commits must not wait for that.
#[cfg(feature = "failpoints")]
#[test]
fn should_commit_while_a_replaced_sst_is_being_checked() {
    const CHECK: &str = "midge::compaction::before_replaced_sst_check";
    // Both bound only a hang: a healthy commit returns at once.
    const WATCHDOG: std::time::Duration = std::time::Duration::from_secs(30);
    const COMMIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let device = with_one_table(&memory);
    let (entered, held) = crossbeam::channel::unbounded();
    let (release, resume) = crossbeam::channel::unbounded::<()>();
    fail::cfg_callback(CHECK, move || {
        entered.send(()).unwrap_or(());
        resume.recv_timeout(WATCHDOG).unwrap_or(());
    })
    .unwrap();
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let mut live = FIRST_TABLE;
    let committed = gate.run(|| {
        let (writer, handle, rows) = reopen(&device, [21; 16], &memory);
        let begin = rows.root.sequence_limit + 1;
        replace_table(&handle, &memory, &mut live, 1).unwrap();

        // Act
        held.recv_timeout(WATCHDOG).unwrap();
        let committed = std::thread::scope(|threads| {
            let (done, commit) = crossbeam::channel::bounded(1);
            let writer = &writer;
            threads.spawn(move || {
                append_one(writer.as_ref(), begin);
                done.send(writer.sync_with_timeout(TIMEOUT)).unwrap_or(());
            });
            let committed = commit.recv_timeout(COMMIT_LIMIT).is_ok();
            release.send(()).unwrap();
            committed
        });
        drop(writer);
        committed
    });
    fail::remove(CHECK);

    // Assert: a clean shutdown still removes the replaced SST.
    assert!(committed, "a commit queued behind replaced SST hashing");
    assert_eq!(tables(&device), [live.name()]);
}
