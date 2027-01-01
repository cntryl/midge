use super::{
    wal::{batch, journal, row},
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp, DATABASE,
};
use crate::selection::{
    local,
    table::{TableId, VerifiedTable},
    wire, Identity,
};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, MidgeError},
    io::{Fs, FsPath, OpenMode, OpenOptions},
    types::EntryType,
};
use cntryl_midge_table::{
    memtable::SkipListMemtable,
    sst::v12::{Builder, Point},
};

mod coverage;
mod inherited;
mod restart;
#[cfg(feature = "failpoints")]
mod seal;
mod worker;

fn write_candidate(device: &CrashDevice, table: Identity) -> TableId {
    let id = TableId {
        database: DATABASE,
        table,
        family: 0,
    };
    let mut bytes = Vec::new();
    Builder {
        table: id.table,
        family: 0,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(
        &mut bytes,
        [Point {
            key: b"key".to_vec(),
            value: Some(vec![]),
            sequence: 2,
            op_type: EntryType::Put,
            expiration: Some(123),
        }],
        &[],
    )
    .unwrap();
    let fs = device.fs();
    let mut file = fs
        .open(
            &FsPath::new(id.name()),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: true,
                truncate: false,
            },
        )
        .unwrap();
    file.write_at(0, bytes.into()).unwrap();
    id
}

fn candidate(device: &CrashDevice, table: Identity) -> VerifiedTable {
    write_candidate(device, table)
        .verify(&device.fs(), ResourceBudget::new(512 * 1024).into())
        .unwrap()
}

fn frozen() -> SkipListMemtable {
    let source = SkipListMemtable::new();
    source
        .put_with_seq(b"key".to_vec(), vec![], 2, Some(123))
        .unwrap();
    source
}

fn pending(device: &CrashDevice) -> local::Journal {
    let mut log = journal(device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let source = frozen();
    let flush = write_candidate(device, [11; 16])
        .verify_flush(&device.fs(), &source, 3, &ResourceBudget::new(512 * 1024))
        .unwrap();
    log.prepare_flush([10; 16], flush).unwrap();
    log
}

fn recovered(device: &CrashDevice) -> (local::Catalog, Vec<u64>) {
    let mut rows = Vec::new();
    let root = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record.seq);
        Ok(())
    })
    .unwrap();
    (local::Catalog::read(&device.fs(), &root).unwrap(), rows)
}

#[test]
fn should_keep_wal_rows_until_the_flush_is_selected() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = pending(&device);
    let (old, old_rows) = recovered(&device);

    // Act
    log.commit_intent([10; 16], [12; 16]).unwrap();
    drop(log);
    device.power_loss_with(|_| 0);
    let (selected, rows) = recovered(&device);

    // Assert
    assert!(old.pending([10; 16]));
    assert_eq!(old.tables().count(), 0);
    assert_eq!(old_rows, [2]);
    assert!(!selected.pending([10; 16]));
    assert_eq!(rows, Vec::<u64>::new());
    let (level, proof) = selected.tables().next().unwrap();
    assert_eq!(level, 0);
    let mut files = device.files();
    files.get_mut(&proof.id().name()).unwrap()[20] ^= 1;
    let damaged = CrashDevice::with_files(&files);
    assert!(local::replay(&damaged.fs(), DATABASE, |_, _| panic!("unsafe replay")).is_err());
}

#[test]
fn should_preserve_the_pending_flush_when_selection_fails_after_metadata_sync() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = pending(&device);
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = log.commit_intent([10; 16], [12; 16]);
    device.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&device);

    // Assert
    assert!(result.is_err());
    assert!(device.fired(fault));
    assert_eq!(rows, [2]);
    assert!(catalog.pending([10; 16]));
    assert_eq!(catalog.tables().count(), 0);
}

#[test]
fn should_sync_an_unproven_output_when_one_edit_stages_and_selects_it() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    log.sync_group([9; 16]).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();
    let table = write_candidate(&device, [11; 16])
        .verify_flush(&device.fs(), &frozen(), 3, &ResourceBudget::new(512 * 1024))
        .and_then(crate::selection::table::FrozenFlush::into_verified)
        .unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: table.id().name(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = log.edit_catalog([10; 16], |catalog| {
        catalog.stage([10; 16], vec![], 0, Some(3), vec![table])?;
        catalog.settle_staged([10; 16], &before)
    });

    // Assert: ROOT never names a table whose bytes may not be on disk.
    assert!(device.fired(fault));
    assert!(result.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
}

#[test]
fn should_keep_compaction_inputs_live_until_the_replacement_is_durable() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = pending(&device);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    let output = candidate(&device, [13; 16]);
    log.prepare_compaction([14; 16], vec![[11; 16]], 1, vec![output.clone()])
        .unwrap();
    let (before, _) = recovered(&device);

    // Act
    log.commit_intent([14; 16], [15; 16]).unwrap();
    assert!(log.commit_intent([14; 16], [16; 16]).is_err());
    drop(log);
    device.power_loss_with(|_| 0);
    let (after, rows) = recovered(&device);

    // Assert
    assert_eq!(before.tables().next().unwrap().1.id().table, [11; 16]);
    assert_eq!(after.tables().collect::<Vec<_>>(), [(1, &output)]);
    assert!(after.retired([11; 16]));
    assert_eq!(rows, Vec::<u64>::new());
    assert!(device
        .files()
        .contains_key(&before.tables().next().unwrap().1.id().name()));
}

#[test]
fn should_recover_the_linked_suffix_when_only_a_covered_wal_prefix_is_retired() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = pending(&device);
    log.rotate([12; 16]).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();
    assert_eq!(log.retire_covered([13; 16]).unwrap(), 0);
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
    log.commit_intent([10; 16], [14; 16]).unwrap();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    log.rotate([15; 16]).unwrap();

    // Act
    let retired = log.retire_covered([16; 16]).unwrap();
    drop(log);
    device.power_loss_with(|_| 0);
    let mut files = device.files();
    let removed = files.remove(&local::segment_path(1).0);
    let suffix = CrashDevice::with_files(&files);

    // Assert
    assert_eq!(retired, 1);
    assert!(
        removed.is_some(),
        "selection cannot unlink reader-pinned files"
    );
    let root = local::read(&suffix.fs(), DATABASE).unwrap();
    assert_eq!(root.retired, 1);
    assert_eq!(root.anchor_sequence, 3);
    assert_eq!(recovered(&suffix).1, [5]);
    files.remove(&local::segment_path(2).0);
    let missing = CrashDevice::with_files(&files);
    assert!(local::replay(&missing.fs(), DATABASE, |_, _| panic!("broken chain")).is_err());
}

#[test]
fn should_retain_a_whole_segment_when_only_one_family_is_flushed() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = pending(&device);
    let other = log.create_family("unflushed", [12; 16]).unwrap();
    let mut txn = batch(4, 1);
    txn.family = other;
    let mut retained = row(5);
    retained.cf_id = other;
    log.append(txn, [Ok([retained])]).unwrap();
    log.rotate([13; 16]).unwrap();
    log.commit_intent([10; 16], [14; 16]).unwrap();

    // Act
    let held = log.retire_covered([15; 16]).unwrap();
    let rows = recovered(&device).1;
    log.drop_family(other, [16; 16]).unwrap();
    let retired = log.retire_covered([17; 16]).unwrap();

    // Assert
    assert_eq!(held, 0);
    assert_eq!(rows, [5]);
    assert_eq!(retired, 1);
    assert!(local::read(&device.fs(), DATABASE).unwrap().wal.is_none());
    assert_eq!(recovered(&device).1, Vec::<u64>::new());
}

#[test]
fn should_restore_exactly_the_selected_local_cut_when_buffered_bytes_survive() {
    // Arrange
    let source = CrashDevice::new();
    let mut log = pending(&source);
    log.commit_intent([10; 16], [12; 16]).unwrap();
    log.rotate([13; 16]).unwrap();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let cut = log.sync_group([14; 16]).unwrap().clone();
    log.append(batch(7, 1), [Ok([row(8)])]).unwrap();
    let orphan = candidate(&source, [21; 16]);
    let backup = CrashDevice::new();
    let destination = CrashDevice::new();

    // Act
    let saved = local::backup(&source.fs(), &backup.fs(), DATABASE, [31; 16]).unwrap();
    log.sync_group([15; 16]).unwrap();
    backup.power_loss_with(|_| 0);
    let restored = local::restore(&backup.fs(), &destination.fs(), DATABASE, [32; 16]).unwrap();
    destination.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&destination);

    // Assert
    assert_eq!(cut, saved);
    assert_eq!(cut, restored);
    assert_eq!(catalog.tables().count(), 1);
    assert_eq!(rows, [5]);
    assert!(!backup.files().contains_key("ROOT"));
    assert!(!destination.files().contains_key(&orphan.id().name()));
    let selected = cut.active.unwrap();
    assert_eq!(
        destination.files()[&local::segment_path(selected.segment).0].len() as u64,
        selected.end
    );
    assert!(local::restore(&backup.fs(), &destination.fs(), DATABASE, [33; 16]).is_err());
    assert_eq!(recovered(&destination).1, [5]);
}

#[test]
fn should_backup_the_pinned_cut_when_wal_and_catalog_move_before_copy() {
    use super::cache::append_one;
    use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT;

    // Arrange
    let source = CrashDevice::new();
    let backup = CrashDevice::new();
    let destination = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (writer, handle) = journal(&source)
        .into_writer_with_catalog(memory.clone())
        .unwrap();
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let pinned = handle.selected(TIMEOUT).unwrap();

    // Act
    append_one(writer.as_ref(), 4);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let next = handle.selected(TIMEOUT).unwrap();
    handle
        .publish(
            next.root(),
            [30; 16],
            local::CatalogEdit::CreateFamily("later".into()),
            TIMEOUT,
        )
        .unwrap();
    let cut = pinned.backup(&backup.fs(), [31; 16]).unwrap();
    backup.power_loss_with(|_| 0);
    let restored = local::restore(&backup.fs(), &destination.fs(), DATABASE, [32; 16]).unwrap();
    destination.power_loss_with(|_| 0);
    let (catalog, rows) = recovered(&destination);
    let (live, current) = recovered(&source);

    // Assert
    assert_eq!(&restored, pinned.root());
    assert_eq!(local::read_backup(&backup.fs()).unwrap(), cut);
    assert_eq!(cut.through, 3);
    assert_eq!(rows, [2]);
    assert_eq!(catalog.family_id("later"), None);
    assert_eq!(current, [2, 5]);
    assert_eq!(live.family_id("later"), Some(1));
    drop((writer, handle, pinned, next));
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reject_a_cut_swapped_between_two_backups_of_the_same_generation() {
    // Arrange
    let source = CrashDevice::new();
    let _journal = pending(&source);
    let first = CrashDevice::new();
    let second = CrashDevice::new();
    local::backup(&source.fs(), &first.fs(), DATABASE, [31; 16]).unwrap();
    local::backup(&source.fs(), &second.fs(), DATABASE, [32; 16]).unwrap();
    let mut mixed = first.files();
    mixed.insert("CUT".into(), second.files()["CUT"].clone());
    let artifact = CrashDevice::with_files(&mixed);
    let target = CrashDevice::new();

    // Act
    let result = local::restore(&artifact.fs(), &target.fs(), DATABASE, [33; 16]);

    // Assert
    assert!(result.is_err());
    assert_eq!(target.files().len(), 0);
    assert_eq!(artifact.files(), mixed);
}

#[test]
fn should_leave_the_destination_untouched_when_a_backup_is_incomplete_or_foreign() {
    // Arrange
    let source = CrashDevice::new();
    let log = pending(&source);
    let backup = CrashDevice::new();
    let cut = local::backup(&source.fs(), &backup.fs(), DATABASE, [31; 16]).unwrap();
    drop(log);
    let mut files = backup.files();
    files.remove(&local::metadata_path(&cut.intents).unwrap().0);
    let incomplete = CrashDevice::with_files(&files);
    let old =
        CrashDevice::with_files(&[("FORMAT".into(), b"midge-format-version=10\n".to_vec())].into());
    let destination = CrashDevice::new();

    // Act
    for (invalid, id) in [
        (&incomplete, DATABASE),
        (&backup, [42; 16]),
        (&old, DATABASE),
    ] {
        let result = local::restore(&invalid.fs(), &destination.fs(), id, [32; 16]);

        // Assert
        assert!(result.is_err());
        assert_eq!(destination.files().len(), 0);
    }
}

#[test]
fn should_refuse_a_previous_format_backup_before_creating_the_destination() {
    // Arrange
    let source = CrashDevice::new();
    let log = pending(&source);
    let backup = CrashDevice::new();
    local::backup(&source.fs(), &backup.fs(), DATABASE, [31; 16]).unwrap();
    drop(log);
    let cut = local::read_backup(&backup.fs()).unwrap();
    let mut files = backup.files();
    files.insert("CUT".into(), wire::encode(*b"MDGEBK11", &cut).unwrap());
    let previous = CrashDevice::with_files(&files);
    let destination = CrashDevice::new();

    // Act
    let result = local::restore(&previous.fs(), &destination.fs(), DATABASE, [32; 16]);

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(previous.files(), files);
    assert!(destination.files().is_empty());
}

#[test]
fn should_keep_restore_unopenable_when_a_selected_object_sync_fails() {
    // Arrange
    let source = CrashDevice::new();
    let log = pending(&source);
    let backup = CrashDevice::new();
    local::backup(&source.fs(), &backup.fs(), DATABASE, [31; 16]).unwrap();
    drop(log);
    let destination = CrashDevice::new();
    let fault = destination.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(1).0,
        nth: 1,
        effect: FaultEffect::After,
        error: FaultError::Io,
    });

    // Act
    let result = local::restore(&backup.fs(), &destination.fs(), DATABASE, [32; 16]);
    destination.power_loss_with(|d| d.options - 1);

    // Assert
    assert!(result.is_err());
    assert!(destination.fired(fault));
    assert!(!destination.files().contains_key("ROOT"));
    assert!(local::read(&destination.fs(), DATABASE).is_err());
}

#[test]
fn should_reject_a_table_that_omits_a_frozen_version_or_range() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let source = frozen();
    let id = write_candidate(&device, [11; 16]);
    let budget = ResourceBudget::new(512 * 1024);
    let before = log.sync_group([8; 16]).unwrap().clone();

    // Act
    source
        .put_with_seq(b"key".to_vec(), b"other".to_vec(), 1, Some(123))
        .unwrap();
    let missing_version = id.verify_flush(&device.fs(), &source, 5, &budget);
    let ranges = frozen();
    ranges.delete_range_with_seq(b"key", b"z", 4).unwrap();
    let missing_range = id.verify_flush(&device.fs(), &ranges, 5, &budget);

    // Assert
    assert!(missing_version.is_err());
    assert!(missing_range.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_refuse_a_flush_when_the_source_gains_a_wal_row_after_table_verification() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let mut extra = row(3);
    extra.key = bytes::Bytes::from_static(b"later");
    log.append(batch(1, 2), [Ok([row(2), extra])]).unwrap();
    let before = log.sync_group([7; 16]).unwrap().clone();
    let source = frozen();
    let budget = ResourceBudget::new(512 * 1024);
    let output = write_candidate(&device, [11; 16])
        .verify_flush(&device.fs(), &source, 4, &budget)
        .unwrap();
    source
        .put_with_seq(b"later".to_vec(), vec![], 3, Some(123))
        .unwrap();

    // Act
    let result = log.prepare_flush([10; 16], output);

    // Assert
    assert!(result.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
    assert_eq!(recovered(&device).1, [2, 3]);
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_recover_all_acknowledged_rows_when_a_valid_flush_omits_a_key() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let mut hidden = row(3);
    hidden.value = Some(bytes::Bytes::from_static(b"earlier"));
    hidden.key = bytes::Bytes::from_static(b"missing");
    log.append(batch(1, 2), [Ok([row(2), hidden])]).unwrap();
    log.rotate([7; 16]).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();
    let source = frozen();
    let output = write_candidate(&device, [11; 16])
        .verify_flush(&device.fs(), &source, 4, &ResourceBudget::new(512 * 1024))
        .unwrap();

    // Act
    let result = log.prepare_flush([10; 16], output);
    drop(log);
    device.power_loss_with(|d| d.options - 1);
    let (catalog, rows) = recovered(&device);

    // Assert
    assert!(result.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
    assert!(!catalog.pending([10; 16]));
    assert_eq!(rows, [2, 3]);
}

#[test]
fn should_reject_a_flush_whose_frontier_splits_a_transaction() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let before = log.sync_group([8; 16]).unwrap().clone();

    // Act
    let source = frozen();
    let output = write_candidate(&device, [11; 16])
        .verify_flush(&device.fs(), &source, 2, &ResourceBudget::new(512 * 1024))
        .unwrap();
    let result = log.prepare_flush([10; 16], output);

    // Assert
    assert!(result.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
}
