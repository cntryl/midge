//! Cold reads while other users of a shared memory ceiling fill it.
use super::*;
use std::time::Duration;

/// Another user of a shared memory ceiling fills it while a cold SST is read.
#[test]
fn should_finish_cold_read_when_shared_memory_is_released() {
    // Arrange: a database whose SST has no open reader, on a shared ceiling.
    let directory = tempfile::tempdir().unwrap();
    let shared = crate::SharedMemoryBudget::new(64 * 1024 * 1024);
    let options = OpenOptions::local(directory.path())
        .memory_budget(crate::MemoryBudget::Bytes(32 * 1024 * 1024))
        .shared_memory_budget(shared.clone())
        .background_compaction_for_testing(false)
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();
    tx.commit(WriteOptions::strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    let engine = Arc::new(Engine::open(options).unwrap());
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    let free = shared.limit_bytes() - shared.used_bytes();
    let other_engine = shared.pool.reserve(free, "another engine").unwrap();

    // Act: read while the ceiling is full, then release the memory.
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = tx
            .get(b"key")
            .map(|value| value.map(|value| value.to_vec()));
        let _ = sender.send(result);
    });
    let while_full = receiver.recv_timeout(Duration::from_secs(1));
    drop(other_engine);
    let result = while_full.or_else(|_| receiver.recv_timeout(Duration::from_secs(5)));

    // Assert: the read ended, with its value or with a resource error.
    match result {
        Ok(Ok(value)) => assert_eq!(value.as_deref(), Some(b"value".as_slice())),
        Ok(Err(MidgeError::ResourceLimit(_))) => {}
        Ok(Err(error)) => panic!("unexpected error: {error}"),
        Err(_) => {
            // Leave the stuck reader's engine alone: closing it would wait too.
            std::mem::forget(engine);
            panic!("the read was still waiting 5 seconds after all memory was released");
        }
    }
}

/// With real engines: another engine's memtable fills the shared ceiling.
#[test]
fn should_finish_cold_read_when_second_engine_fills_then_leaves_shared_memory() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let shared = crate::SharedMemoryBudget::new(48 * 1024 * 1024);
    let options = OpenOptions::local(directory.path())
        .memory_budget(crate::MemoryBudget::Bytes(32 * 1024 * 1024))
        .shared_memory_budget(shared.clone())
        .background_compaction_for_testing(false)
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();
    tx.commit(WriteOptions::strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    let engine = Arc::new(Engine::open(options).unwrap());
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();

    let mut others = Vec::new();
    let mut refusal = String::new();
    let mut index = 0u64;
    for _ in 0..4 {
        let other = Engine::open(
            OpenOptions::in_memory()
                .memory_budget(crate::MemoryBudget::Bytes(48 * 1024 * 1024))
                .shared_memory_budget(shared.clone())
                .with_memtable_size_limit(16 * 1024 * 1024)
                .memtable_flush_threshold_for_testing(16 * 1024 * 1024)
                .build()
                .unwrap(),
        )
        .unwrap();
        let cf_id = other.get_column_family("default").unwrap().id();
        for size in [256 * 1024, 16 * 1024, 1024, 1] {
            loop {
                index += 1;
                let mut write = other.begin_tx(cf_id, TransactionMode::ReadWrite).unwrap();
                if let Err(error) = write
                    .put(index.to_be_bytes().to_vec(), vec![1; size], None)
                    .and_then(|()| write.commit(WriteOptions::buffered()))
                {
                    refusal = error.to_string();
                    break;
                }
            }
        }
        others.push(other);
        if shared.limit_bytes() - shared.used_bytes() < 1024 {
            break;
        }
    }
    // A write transaction stages small rows until the ceiling refuses one,
    // and is still open while the read runs.
    let last = others.last().unwrap();
    let cf_id = last.get_column_family("default").unwrap().id();
    let mut staged = last.begin_tx(cf_id, TransactionMode::ReadWrite).unwrap();
    while let Ok(()) = staged.put(b"k".to_vec(), Vec::new(), None) {
        index += 1;
    }
    let free = shared.limit_bytes() - shared.used_bytes();
    eprintln!("free {free} after {index} writes; refusal: {refusal}");

    // Act
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = tx
            .get(b"key")
            .map(|value| value.map(|value| value.to_vec()));
        let _ = sender.send(result);
    });
    let while_full = receiver.recv_timeout(Duration::from_secs(1));
    drop(staged);
    for mut other in others {
        other.shutdown(Duration::from_secs(30)).unwrap();
    }
    let after = shared.limit_bytes() - shared.used_bytes();
    let result = while_full.or_else(|_| receiver.recv_timeout(Duration::from_secs(5)));

    // Assert
    match result {
        Ok(Ok(value)) => assert_eq!(value.as_deref(), Some(b"value".as_slice())),
        Ok(Err(MidgeError::ResourceLimit(_))) => {}
        Ok(Err(error)) => panic!("unexpected error: {error}"),
        Err(_) => {
            std::mem::forget(engine);
            panic!("the read still waits 5 s after the other engine closed; {free} bytes were free, {after} are free now");
        }
    }
}

#[test]
fn should_report_read_memory_when_other_work_holds_the_ceiling() {
    // Arrange: a cold SST, and a shared ceiling that is then filled.
    let directory = tempfile::tempdir().unwrap();
    let shared = crate::SharedMemoryBudget::new(64 * 1024 * 1024);
    let options = OpenOptions::local(directory.path())
        .memory_budget(crate::MemoryBudget::Bytes(32 * 1024 * 1024))
        .shared_memory_budget(shared.clone())
        .background_compaction_for_testing(false)
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();
    tx.commit(WriteOptions::strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    let engine = Engine::open(options).unwrap();
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    let free = shared.limit_bytes() - shared.used_bytes();
    let _other_engine = shared.pool.reserve(free, "another engine").unwrap();

    // Act
    let read = tx.get(b"key");
    let scan = tx
        .scan(&crate::Query::new())
        .and_then(crate::ScanIterator::try_collect);

    // Assert
    for refused in [read.map(drop), scan.map(drop)] {
        assert!(
            matches!(&refused, Err(MidgeError::ResourceLimit(limit))
                if limit.reason() == crate::ResourceLimitReason::ReadMemory
                    && limit.family() == Some(cf.id())),
            "{refused:?}"
        );
    }
}
