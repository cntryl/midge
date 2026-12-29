use super::{inventory, Engine, OpenOptions, Path};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{local, wal::Transaction, Root};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};
use std::sync::Arc;

fn selected_backup(artifact: &Path) -> Root {
    let source = tempfile::tempdir().unwrap();
    let fs = Arc::new(RealFs::open_existing(source.path()).unwrap());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, recovered) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    let family = journal.create_family("events", [2; 16]).unwrap();
    let record = TxnBatchRecord {
        cf_id: family,
        op: WalOpKind::Put,
        key: b"key".as_slice().into(),
        value: Some(b"value".as_slice().into()),
        seq: 2,
        expiration: None,
        range_end: None,
    };
    let txn = Transaction {
        id: 1,
        family,
        begin: 1,
        commit: 3,
    };
    journal.append(txn, [Ok([record.clone()])]).unwrap();
    journal.rotate([3; 16]).unwrap();
    let rows = local::recover_memtables(fs.as_ref(), recovered.root.database, &memory).unwrap();
    let factory = local::TableFactory::new(
        &journal,
        family,
        4096,
        cntryl_midge_core::codec::CompressionPolicy::None,
    )
    .unwrap();
    let flush = factory
        .flush(&rows.memtables[&family], txn.commit, &memory)
        .unwrap();
    journal.prepare_flush([4; 16], flush).unwrap();
    journal.commit_intent([4; 16], [5; 16]).unwrap();
    journal.retire_covered([6; 16]).unwrap();
    let next = Transaction {
        id: 2,
        family,
        begin: 4,
        commit: 6,
    };
    journal
        .append(next, [Ok([TxnBatchRecord { seq: 5, ..record }])])
        .unwrap();
    journal.sync_group([7; 16]).unwrap();
    let backup = RealFs::open_existing(artifact).unwrap();
    local::backup(fs.as_ref(), &backup, recovered.root.database, [8; 16]).unwrap()
}

#[test]
fn should_recover_the_selected_cut_when_restoring_a_format_12_backup() {
    // Arrange
    let artifact = tempfile::tempdir().unwrap();
    let root = selected_backup(artifact.path());
    let before = inventory(artifact.path());
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("restored");

    // Act
    let manifest = Engine::restore_backup(
        artifact.path(),
        OpenOptions::local(target.clone()).build().unwrap(),
    )
    .unwrap();
    let fs = RealFs::open_existing(&target).unwrap();
    let catalog = local::Catalog::read(&fs, &root).unwrap();
    let mut replayed = Vec::new();
    let restored = local::replay(&fs, root.database, |_, row| {
        replayed.push(row.seq);
        Ok(())
    })
    .unwrap();

    // Assert
    assert_eq!(restored, root);
    assert_eq!(manifest.database_format_version, 12);
    assert_eq!(manifest.durability_frontier, 6);
    assert_eq!(manifest.objects.len(), before.len());
    assert_eq!(catalog.family_id("events"), Some(1));
    assert_eq!(catalog.family_frontier(1).unwrap(), 3);
    assert_eq!(replayed, [5]);
    assert_eq!(inventory(artifact.path()), before);
}

#[test]
fn should_preserve_both_stores_when_a_selected_restore_target_is_occupied() {
    // Arrange
    let artifact = tempfile::tempdir().unwrap();
    selected_backup(artifact.path());
    let target = tempfile::tempdir().unwrap();
    std::fs::write(target.path().join("existing"), b"keep").unwrap();
    let source_before = inventory(artifact.path());
    let before = inventory(target.path());

    // Act
    let result = Engine::restore_backup(
        artifact.path(),
        OpenOptions::local(target.path().to_owned())
            .build()
            .unwrap(),
    );

    // Assert
    assert!(result.is_err());
    assert_eq!(inventory(artifact.path()), source_before);
    assert_eq!(inventory(target.path()), before);
}

#[test]
fn should_leave_the_restore_root_absent_when_the_selected_cut_is_damaged() {
    // Arrange
    let artifact = tempfile::tempdir().unwrap();
    let root = selected_backup(artifact.path());
    let segment = local::segment_path(root.active.unwrap().segment);
    std::fs::write(artifact.path().join(segment.0), b"torn").unwrap();
    let before = inventory(artifact.path());
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("absent").join("restore");

    // Act
    let result = Engine::restore_backup(
        artifact.path(),
        OpenOptions::local(target.clone()).build().unwrap(),
    );

    // Assert
    assert!(result.is_err());
    assert!(!target.parent().unwrap().exists());
    assert_eq!(inventory(artifact.path()), before);
}
