//! Spill admission, intent ordering, cleanup, and WAL framing.

use crate::spill_fixture::{
    assert_spill_members, default_cf, fill_transaction, open_local, read_wal_frames, spill_files,
    spill_shutdown_timeout,
};
use bytes::Bytes;
use cntryl_midge::__internal::wal::WalOpKind;
use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, OpenOptions, Query, TransactionMode, WriteOptions,
};
use std::fs;
use tempfile::TempDir;

const SMALL_POOL_BYTES: usize = 24 * 1024;
const VALUE_BYTES: usize = 12 * 1024;

#[test]
fn should_batch_spill_when_two_transactions_pressure_the_shared_resident_pool() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), SMALL_POOL_BYTES);
    let cf = default_cf(&engine);
    let mut first = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin first transaction");
    let mut second = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin second transaction");

    // Act
    first
        .put(b"first".to_vec(), vec![b'a'; VALUE_BYTES], None)
        .expect("put first value");
    second
        .put(b"second".to_vec(), vec![b'b'; VALUE_BYTES], None)
        .expect("put second value");
    let before_full_batch = spill_files(temp.path());
    let staged = engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .memory_budget
        .unwrap();
    second
        .put(b"tail".to_vec(), vec![b'c'; VALUE_BYTES], None)
        .expect("fill the spill staging allowance");
    let spills = spill_files(temp.path());
    let first_value = first.get(b"first").expect("read first intent");
    let second_value = second.get(b"second").expect("read second intent");
    let tail_value = second.get(b"tail").expect("read staged tail");
    first.rollback().expect("rollback first transaction");
    second.rollback().expect("rollback second transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert_eq!(before_full_batch, [] as [std::path::PathBuf; 0]);
    assert!((SMALL_POOL_BYTES..2 * SMALL_POOL_BYTES).contains(&staged.transaction_bytes));
    assert!(
        !spills.is_empty(),
        "a full staging batch must become a physical run"
    );
    assert_eq!(first_value.unwrap().as_ref(), vec![b'a'; VALUE_BYTES]);
    assert_eq!(second_value.unwrap().as_ref(), vec![b'b'; VALUE_BYTES]);
    assert_eq!(tail_value.unwrap().as_ref(), vec![b'c'; VALUE_BYTES]);
}

#[test]
fn should_create_engine_private_runs_under_txn_when_durable_transaction_spills() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");

    // Act
    fill_transaction(&mut tx, "durable", 4, 8 * 1024);
    let files = spill_files(temp.path());
    let all_are_files = files.iter().all(|path| path.is_file());
    tx.rollback().expect("rollback transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(!files.is_empty(), "durable pressure must create spill runs");
    assert!(files
        .iter()
        .all(|path| path.starts_with(temp.path().join("txn"))));
    assert!(all_are_files);
}

#[test]
fn should_read_latest_point_intent_after_spilling() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    tx.put(b"point".to_vec(), b"before-spill".to_vec(), None)
        .expect("put initial point value");

    // Act
    fill_transaction(&mut tx, "point-fill", 4, 8 * 1024);
    let before_update = tx.get(b"point").expect("read spilled point");
    tx.put(b"point".to_vec(), b"after-spill".to_vec(), None)
        .expect("replace point value");
    let after_update = tx.get(b"point").expect("read latest point");
    let had_spills = !spill_files(temp.path()).is_empty();
    tx.rollback().expect("rollback transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(had_spills, "test must cross a physical spill boundary");
    assert_eq!(before_update, Some(Bytes::from_static(b"before-spill")));
    assert_eq!(after_update, Some(Bytes::from_static(b"after-spill")));
}

#[test]
fn should_merge_transaction_intents_when_scanning_after_spill() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut seed = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin seed transaction");
    seed.put(b"scan:base".to_vec(), b"snapshot".to_vec(), None)
        .expect("seed snapshot value");
    seed.commit(WriteOptions::sync()).expect("commit seed");

    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin scanning transaction");
    tx.put(b"scan:a".to_vec(), b"resident-or-spilled-a".to_vec(), None)
        .expect("put scan a");
    fill_transaction(&mut tx, "outside-prefix", 4, 8 * 1024);
    tx.put(b"scan:b".to_vec(), b"resident-or-spilled-b".to_vec(), None)
        .expect("put scan b");
    tx.put(b"scan:base".to_vec(), b"overridden".to_vec(), None)
        .expect("override snapshot value");

    // Act
    let rows = tx
        .scan(&Query::new().prefix(Bytes::from_static(b"scan:")))
        .expect("scan intents")
        .try_collect()
        .expect("collect scan intents");
    let had_spills = !spill_files(temp.path()).is_empty();
    tx.rollback().expect("rollback transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(had_spills, "test must merge at least one spill run");
    assert_eq!(
        rows,
        vec![
            (
                Bytes::from_static(b"scan:a"),
                Bytes::from_static(b"resident-or-spilled-a")
            ),
            (
                Bytes::from_static(b"scan:b"),
                Bytes::from_static(b"resident-or-spilled-b")
            ),
            (
                Bytes::from_static(b"scan:base"),
                Bytes::from_static(b"overridden")
            ),
        ]
    );
}

#[test]
fn should_return_reverse_rows_in_descending_order_given_prefix_and_limit_when_scanning() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin scanning transaction");
    tx.put(b"scan:a".to_vec(), b"a".to_vec(), None)
        .expect("put scan a");
    tx.put(b"scan:b".to_vec(), b"b".to_vec(), None)
        .expect("put scan b");
    fill_transaction(&mut tx, "outside-prefix", 4, 8 * 1024);
    tx.put(b"scan:c".to_vec(), b"c".to_vec(), None)
        .expect("put scan c");
    tx.put(b"scan:d".to_vec(), b"d".to_vec(), None)
        .expect("put scan d");
    let had_spills = !spill_files(temp.path()).is_empty();

    // Act
    let mut scan = tx
        .scan(
            &Query::new()
                .prefix(Bytes::from_static(b"scan:"))
                .reverse()
                .limit(3),
        )
        .expect("reverse prefix scan");
    let mut rows = Vec::new();
    for row in scan.by_ref() {
        rows.push(row.expect("reverse scan row"));
    }

    // Assert
    assert!(had_spills, "reverse scan must merge a physical spill run");
    assert!(scan.exhausted());
    assert!(scan.next().is_none());
    assert_eq!(
        rows,
        vec![
            (Bytes::from_static(b"scan:d"), Bytes::from_static(b"d")),
            (Bytes::from_static(b"scan:c"), Bytes::from_static(b"c")),
            (Bytes::from_static(b"scan:b"), Bytes::from_static(b"b")),
        ]
    );
    drop(scan);
    tx.rollback().expect("rollback scanning transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");
}

#[test]
fn should_preserve_transaction_atomicity_given_spill_run_read_failure_when_committing() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin spilled transaction");
    fill_transaction(&mut tx, "atomic", 6, 8 * 1024);
    let data_run = spill_files(temp.path())
        .into_iter()
        .find(|path| path.extension().is_some_and(|extension| extension == "run"))
        .expect("transaction must create a data run");
    fs::remove_file(&data_run).expect("remove spill data run");

    // Act
    let result = tx.commit(WriteOptions::sync());
    let read = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read after failed commit");

    // Assert
    assert!(matches!(
        result,
        Err(MidgeError::Io(_) | MidgeError::Corruption(_))
    ));
    for index in 0..6 {
        assert_eq!(
            read.get(format!("atomic-{index:03}").as_bytes())
                .expect("read key after failed commit"),
            None,
            "spill read failure must not partially publish transaction key {index}"
        );
    }
    drop(read);
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");
    let mut reopened = open_local(temp.path(), 8 * 1024);
    assert_spill_members(&reopened, "atomic", 6, None);
    reopened
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown recovered failed transaction");
}

#[test]
fn should_preserve_put_delete_insert_ordinals_across_spill_runs() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    tx.put(b"ordered".to_vec(), b"first".to_vec(), None)
        .expect("put ordered value");
    fill_transaction(&mut tx, "ordinal-a", 2, 8 * 1024);
    tx.delete(b"ordered".to_vec())
        .expect("delete ordered value");
    fill_transaction(&mut tx, "ordinal-b", 2, 8 * 1024);
    tx.insert(b"ordered".to_vec(), b"final".to_vec(), None)
        .expect("insert replacement");
    let before_commit = tx.get(b"ordered").expect("read latest ordinal");
    let had_spills = !spill_files(temp.path()).is_empty();

    // Act
    tx.commit(WriteOptions::sync()).expect("commit transaction");
    let read = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read transaction");
    let after_commit = read.get(b"ordered").expect("read committed ordinal");
    drop(read);
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(had_spills, "ordinal sequence must cross spill runs");
    assert_eq!(before_commit, Some(Bytes::from_static(b"final")));
    assert_eq!(after_commit, Some(Bytes::from_static(b"final")));
}

#[test]
fn should_reject_duplicate_insert_when_duplicate_is_in_older_spill_run() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    tx.insert(b"duplicate".to_vec(), b"first".to_vec(), None)
        .expect("insert first value");
    fill_transaction(&mut tx, "duplicate-fill", 3, 8 * 1024);
    tx.insert(b"duplicate".to_vec(), b"second".to_vec(), None)
        .expect("record duplicate insert intent");
    let had_spills = !spill_files(temp.path()).is_empty();

    // Act
    let result = tx.commit(WriteOptions::sync());
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(
        had_spills,
        "duplicate must be resolved across a spill boundary"
    );
    assert!(matches!(result, Err(MidgeError::InvalidArgument(_))));
}

#[test]
fn should_remove_spill_runs_when_transaction_rolls_back() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    fill_transaction(&mut tx, "rollback", 4, 8 * 1024);
    let before = spill_files(temp.path());

    // Act
    tx.rollback().expect("rollback transaction");
    let after = spill_files(temp.path());
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(!before.is_empty(), "rollback test must create spill runs");
    assert!(
        after.is_empty(),
        "rollback must remove every spill run: {after:?}"
    );
}

#[test]
fn should_remove_spill_runs_when_transaction_is_dropped() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    fill_transaction(&mut tx, "drop", 4, 8 * 1024);
    let before = spill_files(temp.path());

    // Act
    drop(tx);
    let after = spill_files(temp.path());
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown engine");

    // Assert
    assert!(!before.is_empty(), "drop test must create spill runs");
    assert!(
        after.is_empty(),
        "drop must remove every spill run: {after:?}"
    );
}

#[test]
fn should_return_resource_limit_when_memory_mode_exhausts_transaction_pool() {
    // Arrange
    let mut engine = Engine::open(
        OpenOptions::in_memory()
            .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
            .transaction_memory_pool_size(8 * 1024)
            .build()
            .expect("build memory options"),
    )
    .expect("open memory engine");
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");

    // Act
    let mut resource_error = None;
    for index in 0..8 {
        if let Err(error) = tx.put(
            format!("memory-{index:02}").into_bytes(),
            vec![b'm'; 8 * 1024],
            None,
        ) {
            resource_error = Some(error);
            break;
        }
    }
    drop(tx);
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown memory engine");

    // Assert
    assert!(
        matches!(resource_error, Some(MidgeError::ResourceLimit(_))),
        "memory mode must refuse growth instead of spilling: {resource_error:?}"
    );
}

#[test]
fn should_remove_orphaned_spill_runs_when_engine_starts() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut initialized = open_local(temp.path(), SMALL_POOL_BYTES);
    initialized
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown initialized engine");
    let txn_dir = temp.path().join("txn");
    fs::create_dir_all(&txn_dir).expect("create txn dir");
    fs::write(
        txn_dir.join("0000000000000001-00000000.run"),
        b"uncommitted spill residue",
    )
    .expect("write orphan spill run");

    // Act
    let mut reopened = open_local(temp.path(), SMALL_POOL_BYTES);
    let remaining = spill_files(temp.path());
    reopened
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown reopened engine");

    // Assert
    assert!(
        remaining.is_empty(),
        "startup must remove orphaned uncommitted spill files: {remaining:?}"
    );
}

#[test]
fn should_frame_large_transaction_with_one_commit_marker() {
    // Arrange
    let temp = TempDir::new().expect("temp dir");
    let mut engine = open_local(temp.path(), 8 * 1024);
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin transaction");
    fill_transaction(&mut tx, "chunked", 12, 8 * 1024);
    let logical_value_bytes = 12 * 8 * 1024;

    // Act
    tx.commit(WriteOptions::sync())
        .expect("commit large transaction");
    engine
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown committed engine");
    let frames = read_wal_frames(&crate::common::open_wal_segment(temp.path()));
    let records = frames.iter().map(|(record, _)| record).collect::<Vec<_>>();

    let mut reopened = open_local(temp.path(), 8 * 1024);
    assert_spill_members(&reopened, "chunked", 12, Some(&[b'x'; 8 * 1024]));
    reopened
        .shutdown(spill_shutdown_timeout())
        .expect("shutdown reopened engine");

    // Assert
    assert_eq!(
        records.first().map(|record| record.op),
        Some(WalOpKind::TxnBegin)
    );
    assert_eq!(
        records.last().map(|record| record.op),
        Some(WalOpKind::TxnCommit)
    );
    assert!(
        records.len() >= 4,
        "large transaction must use more than one bounded chunk: {records:?}"
    );
    assert!(records
        .iter()
        .all(|record| record.op != WalOpKind::TxnBatch));
    assert_eq!(
        records
            .iter()
            .filter(|record| record.op == WalOpKind::TxnCommit)
            .count(),
        1
    );
    assert!(
        frames
            .iter()
            .all(|(_, payload_len)| *payload_len < logical_value_bytes),
        "no WAL frame may reconstruct the complete transaction"
    );
}
