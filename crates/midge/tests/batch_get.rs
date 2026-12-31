use cntryl_midge::{
    Bytes, Clock, DynEngine, Engine, ErasedEngine, MidgeResult, OpenOptions, Transaction,
    TransactionApi, TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct TestClock(AtomicU64);

impl Clock for TestClock {
    fn now_millis(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[test]
fn should_match_point_reads_when_batches_cross_chunks_and_snapshot_sources() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = Arc::new(TestClock(AtomicU64::new(100_000)));
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .ttl_clock(clock.clone())
            .build()?,
    )?;
    let cf = engine.create_column_family("batch")?;
    let mut older = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    for key in [b"a", b"b", b"c", b"d", b"e"] {
        older.put(key.to_vec(), b"old".to_vec(), None)?;
    }
    older.commit(WriteOptions::sync())?;
    engine.flush_cf(&cf)?;
    let mut newer = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    newer.put(b"a".to_vec(), b"expires".to_vec(), Some(1))?;
    newer.delete(b"b".to_vec())?;
    newer.delete_range(b"c".to_vec(), b"e".to_vec())?;
    newer.commit(WriteOptions::sync())?;
    engine.flush_cf(&cf)?;
    let before_expiry = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    clock.0.store(102_000, Ordering::Relaxed);
    let mut after_expiry = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    after_expiry.put(b"c".to_vec(), b"staged".to_vec(), None)?;
    after_expiry.delete(b"e".to_vec())?;
    after_expiry.put(b"f".to_vec(), b"new".to_vec(), None)?;
    let pattern: [&[u8]; 8] = [b"missing", b"e", b"b", b"a", b"c", b"d", b"f", b"c"];
    let keys: Vec<_> = pattern.into_iter().cycle().take(261).collect();

    // Act
    let before = before_expiry.batch_get(&keys)?;
    let after = TransactionApi::batch_get(&after_expiry, &keys)?;

    // Assert
    assert_eq!(before, scalar(&before_expiry, &keys)?);
    assert_eq!(after, scalar(&after_expiry, &keys)?);
    assert_eq!(
        &before[..8],
        &[
            None,
            Some(Bytes::from_static(b"old")),
            None,
            Some(Bytes::from_static(b"expires")),
            None,
            None,
            None,
            None
        ]
    );
    assert_eq!(
        &after[..8],
        &[
            None,
            None,
            None,
            None,
            Some(Bytes::from_static(b"staged")),
            None,
            Some(Bytes::from_static(b"new")),
            Some(Bytes::from_static(b"staged"))
        ]
    );
    assert_eq!(after_expiry.batch_get(&[])?, [] as [Option<Bytes>; 0]);
    assert_eq!(
        after_expiry.batch_get(&[b"c"])?,
        [Some(Bytes::from_static(b"staged"))]
    );
    let erased = ErasedEngine::new(engine);
    let erased_tx = DynEngine::begin_tx(&erased, cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(
        erased_tx.batch_get(&pattern)?,
        [
            None,
            Some(Bytes::from_static(b"old")),
            None,
            None,
            None,
            None,
            None,
            None
        ]
    );
    Ok(())
}

#[test]
fn should_match_point_reads_when_a_transaction_spills_and_then_stages_overrides() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .transaction_memory_pool_size(64 * 1024)
            .build()?,
    )?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(b"covered".to_vec(), b"old".to_vec(), None)?;
    tx.put(b"cxx".to_vec(), b"old range victim".to_vec(), None)?;
    tx.put(b"kept".to_vec(), b"spilled".to_vec(), None)?;
    tx.delete_range(b"c".to_vec(), b"d".to_vec())?;
    for index in 0..128_u32 {
        tx.put(index.to_be_bytes().to_vec(), vec![1; 4096], None)?;
    }
    tx.put(b"covered".to_vec(), b"latest".to_vec(), None)?;
    tx.delete(b"deleted".to_vec())?;
    assert!(std::fs::read_dir(directory.path().join("txn"))?
        .next()
        .is_some());
    let first = 0_u32.to_be_bytes();
    let keys: [&[u8]; 7] = [
        b"covered", b"kept", b"cxx", b"miss", b"deleted", &first, b"kept",
    ];

    // Act
    let actual = tx.batch_get(&keys)?;

    // Assert
    assert_eq!(actual, scalar(&tx, &keys)?);
    assert_eq!(
        actual,
        vec![
            Some(Bytes::from_static(b"latest")),
            Some(Bytes::from_static(b"spilled")),
            None,
            None,
            None,
            Some(Bytes::from(vec![1; 4096])),
            Some(Bytes::from_static(b"spilled"))
        ]
    );
    Ok(())
}

fn scalar(tx: &Transaction, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
    keys.iter().map(|key| tx.get(key)).collect()
}
