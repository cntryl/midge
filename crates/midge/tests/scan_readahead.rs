//! Scans that bypass the block cache read ahead through the reader's file
//! handle (#945). These scans cross several readahead windows in both
//! directions and compare against the keys that were written, so a window that
//! was mis-sliced, mis-clipped or replaced at the wrong offset would show up as
//! a wrong, missing or duplicated row.

use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, OpenOptions, OpenOptionsBuilder, Query, TransactionMode,
    WriteOptions,
};
use tempfile::TempDir;

/// Two SSTs of about 450 KiB each, so a full scan replaces its 256 KiB
/// readahead window several times per file.
const KEYS_PER_SST: usize = 6_000;
const VALUE_BYTES: usize = 64;

fn key(index: usize) -> Vec<u8> {
    format!("key:{index:08}").into_bytes()
}

fn value(index: usize) -> Vec<u8> {
    let mut value = index.to_le_bytes().to_vec();
    value.resize(VALUE_BYTES, b'v');
    value
}

fn open_two_sst_engine(options: OpenOptionsBuilder) -> (Engine, cntryl_midge::ColumnFamilyHandle) {
    let engine = Engine::open(
        options
            .background_compaction_for_testing(false)
            .build()
            .expect("build local options"),
    )
    .expect("open local engine");
    let cf = engine
        .create_column_family("readahead")
        .expect("create column family");
    for sst in 0..2 {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        for index in 0..KEYS_PER_SST {
            let global = index * 2 + sst;
            tx.put(key(global), value(global), None).expect("put");
        }
        tx.commit(WriteOptions::buffered()).expect("commit");
        engine.flush_cf(&cf).expect("flush");
    }
    (engine, cf)
}

fn collect(engine: &Engine, cf: &cntryl_midge::ColumnFamilyHandle, query: &Query) -> Vec<usize> {
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    tx.scan(query)
        .expect("scan")
        .map(|row| {
            let (key, value) = row.expect("row");
            let text = std::str::from_utf8(&key).expect("utf8 key");
            let index: usize = text["key:".len()..].parse().expect("key index");
            assert_eq!(value, self::value(index), "value of {text}");
            index
        })
        .collect()
}

#[test]
fn should_return_every_row_in_order_given_multi_window_ssts_when_scanning_forward() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, cf) = open_two_sst_engine(OpenOptions::local(temp_dir.path()));

    // Act
    let rows = collect(&engine, &cf, &Query::new());

    // Assert
    let expected: Vec<usize> = (0..KEYS_PER_SST * 2).collect();
    assert_eq!(rows, expected);
}

#[test]
fn should_return_every_row_in_order_given_multi_window_ssts_when_scanning_in_reverse() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, cf) = open_two_sst_engine(OpenOptions::local(temp_dir.path()));

    // Act
    let rows = collect(&engine, &cf, &Query::new().reverse());

    // Assert
    let expected: Vec<usize> = (0..KEYS_PER_SST * 2).rev().collect();
    assert_eq!(rows, expected);
}

#[test]
fn should_return_exactly_the_bounded_range_given_no_limit_when_scanning_both_directions() {
    // Arrange: a bounded range without a limit bypasses the cache and reads
    // ahead, but only within its own blocks.
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, cf) = open_two_sst_engine(OpenOptions::local(temp_dir.path()));
    let bounded = Query::new()
        .start_key(key(5_000).into())
        .end_key(key(5_100).into());

    // Act
    let forward = collect(&engine, &cf, &bounded);
    let reverse = collect(&engine, &cf, &bounded.clone().reverse());

    // Assert
    let expected: Vec<usize> = (5_000..5_100).collect();
    assert_eq!(forward, expected);
    assert_eq!(reverse, expected.iter().rev().copied().collect::<Vec<_>>());
}

#[test]
fn should_release_overlapping_scan_memory_when_paused_cursors_drop() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, family) = open_two_sst_engine(
        OpenOptions::local(temp_dir.path()).memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024)),
    );
    let mut writer = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin range deletes");
    for start in (3_200..4_800).step_by(20) {
        writer.delete_range(key(start), key(start + 21)).unwrap();
    }
    writer.commit(WriteOptions::buffered()).unwrap();
    engine.flush_cf(&family).unwrap();
    let reader = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    let point = key(0);
    assert_eq!(reader.get(&point).unwrap().unwrap(), value(0));
    let read_bytes = || {
        engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .memory_budget
            .unwrap()
            .read_bytes
    };
    let point_bytes = read_bytes();

    // Act: initialize each scan against the same overlapping SSTs, then keep
    // its decoder, readahead and tombstone sweep alive after the first row.
    let forward = Query::new();
    let reverse = Query::new().reverse();
    let mut paused = Vec::new();
    let mut backpressure = false;
    for (query, first) in [(&forward, 0), (&reverse, KEYS_PER_SST * 2 - 1)]
        .into_iter()
        .cycle()
        .take(128)
    {
        let mut scan = reader.scan(query).unwrap();
        match scan.next().expect("first scan result") {
            Ok((row_key, row_value)) => {
                assert_eq!(row_key, key(first));
                assert_eq!(row_value, value(first));
                paused.push(scan);
            }
            Err(MidgeError::ResourceLimit(_)) => {
                backpressure = true;
                break;
            }
            Err(error) => panic!("unexpected scan failure: {error:?}"),
        }
    }
    let paused_bytes = read_bytes();
    let admitted = paused.len();
    drop(paused);
    let released_bytes = read_bytes();

    // Assert
    assert!(admitted >= 2, "both scan directions must make progress");
    assert!(backpressure, "paused scans must encounter a typed limit");
    assert!(paused_bytes > point_bytes && released_bytes < paused_bytes);
    assert_eq!(reader.get(&point).unwrap().unwrap(), value(0));
    let expected = (0..3_200).chain(4_801..KEYS_PER_SST * 2);
    assert_eq!(
        collect(&engine, &family, &forward),
        expected.clone().collect::<Vec<_>>()
    );
    assert_eq!(
        collect(&engine, &family, &reverse),
        expected.rev().collect::<Vec<_>>()
    );
}
