//! The async callers example keeps its promises on slow cloud storage.
#![cfg(feature = "cloud-aws")]

#[path = "../examples/async_callers.rs"]
mod async_callers;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use cntryl_midge::__internal::simulation::{Operation, Schedule, SimulatedObjectStore};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions, Query,
    TransactionMode, WriteOptions,
};

const WAIT: Duration = Duration::from_secs(60);
const ROWS: u32 = 256;

fn open(cache: &Path, store: &SimulatedObjectStore) -> MidgeResult<Engine> {
    let location = CloudStorageLocation::new(
        CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
        "async/",
    );
    let options = OpenOptions::cloud(cache, location)
        .object_store_for_testing(Arc::new(store.process()))
        .background_compaction_for_testing(false)
        .build()?;
    Engine::open(options)
}

/// 4 MiB that does not compress, so a scan takes many provider requests.
fn value(row: u32) -> Vec<u8> {
    let mut state = u64::from(row) + 1;
    (0..16 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// A database whose rows are only in the cloud, as after a move to a new host.
fn cold_engine(store: &SimulatedObjectStore, cache: &Path) -> MidgeResult<Arc<Engine>> {
    let first = tempfile::tempdir()?;
    let mut engine = open(first.path(), store)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    for row in 0..ROWS {
        tx.put(row.to_be_bytes().to_vec(), value(row), None)?;
    }
    tx.commit(WriteOptions::strict())?;
    engine.flush_cf(&engine.get_column_family("default").expect("default family"))?;
    engine.shutdown(WAIT)?;
    drop(engine);
    Ok(Arc::new(open(cache, store)?))
}

fn close(engine: Arc<Engine>) -> MidgeResult<()> {
    let mut engine = Arc::try_unwrap(engine)
        .ok()
        .expect("no task keeps the engine");
    engine.shutdown(WAIT)
}

fn on_one_thread<T>(work: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, work)
}

/// Count how often another task of the same thread gets to run.
fn count_turns() -> Rc<Cell<u64>> {
    let turns = Rc::new(Cell::new(0));
    let counter = Rc::clone(&turns);
    tokio::task::spawn_local(async move {
        loop {
            counter.set(counter.get() + 1);
            tokio::task::yield_now().await;
        }
    });
    turns
}

#[test]
fn should_keep_other_tasks_running_when_a_cold_scan_waits_for_the_provider() -> MidgeResult<()> {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let cache = tempfile::tempdir()?;
    let engine = cold_engine(&store, cache.path())?;
    store.delay_requests("async/", Duration::from_millis(20));

    // Act
    let (turns, keys, sent) = on_one_thread(async {
        let turns = count_turns();
        let (mut rows, scan) = async_callers::stream_rows(Arc::clone(&engine), 0, Query::new(), 4);
        let mut keys = Vec::new();
        keys.extend(rows.recv().await.map(|(key, _)| key));
        let before_first_row = turns.get();
        while let Some((key, _)) = rows.recv().await {
            keys.push(key);
        }
        (before_first_row, keys, scan.await.expect("scan task"))
    });

    // Assert
    assert!(turns > 0, "the scan held the only async thread");
    assert_eq!(sent?, u64::from(ROWS));
    let expected: Vec<_> = (0..ROWS).map(|row| row.to_be_bytes().to_vec()).collect();
    assert_eq!(keys, expected);
    close(engine)
}

#[test]
fn should_stop_asking_the_provider_when_the_receiver_is_dropped() -> MidgeResult<()> {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let cache = tempfile::tempdir()?;
    let engine = cold_engine(&store, cache.path())?;
    let reads = || -> u64 {
        let counts = store.request_counts();
        [Operation::Get, Operation::RangeRead]
            .iter()
            .filter_map(|operation| counts.get(operation))
            .sum()
    };

    // Act
    let start = reads();
    let sent = on_one_thread(async {
        let (mut rows, scan) = async_callers::stream_rows(Arc::clone(&engine), 0, Query::new(), 1);
        rows.recv().await.expect("first row");
        drop(rows);
        scan.await.expect("scan task")
    })?;
    let stopped = reads() - start;
    let whole = engine
        .begin_tx(0, TransactionMode::ReadOnly)?
        .count_scan(&Query::new())?;
    let complete = reads() - start - stopped;

    // Assert
    assert!(sent < u64::from(ROWS), "{sent} rows");
    assert_eq!(whole, u64::from(ROWS));
    assert!(stopped * 2 < complete, "{stopped} requests of {complete}");
    close(engine)
}

#[test]
fn should_answer_a_commit_when_the_upload_is_slow_and_when_it_is_refused() -> MidgeResult<()> {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let cache = tempfile::tempdir()?;
    let engine = Arc::new(open(cache.path(), &store)?);
    let mut write = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    write.put(b"key".to_vec(), b"value".to_vec(), None)?;
    let mut stale = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    stale.assert_value(b"key".to_vec(), None)?;
    store.delay_requests("async/", Duration::from_millis(20));

    // Act
    let (turns, committed, refused) = on_one_thread(async {
        let turns = count_turns();
        let committed = async_callers::commit(write, WriteOptions::strict()).await;
        let during = turns.get();
        let refused = async_callers::commit(stale, WriteOptions::strict()).await;
        (during, committed, refused)
    });

    // Assert
    assert!(turns > 0, "the commit held the only async thread");
    assert!(engine.cloud_durable_sequence()? >= committed?);
    assert!(
        matches!(refused, Err(MidgeError::WriteConflict(_))),
        "{refused:?}"
    );
    close(engine)
}
