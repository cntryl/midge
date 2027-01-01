use cntryl_midge::{
    Bytes, Clock, DynEngine, Engine, ErasedEngine, MemoryBudget, MidgeResult, OpenOptions,
    Transaction, TransactionApi, TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
    older.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let mut newer = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    newer.put(b"a".to_vec(), b"expires".to_vec(), Some(1))?;
    newer.delete(b"b".to_vec())?;
    newer.delete_range(b"c".to_vec(), b"e".to_vec())?;
    newer.commit(WriteOptions::strict())?;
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

#[test]
fn should_resume_a_bounded_batch_when_flushed_values_exceed_the_limit() -> MidgeResult<()> {
    // Arrange
    const VALUE_BYTES: usize = 64 * 1024;
    const LIMIT: usize = 1024 * 1024;
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .memory_budget(MemoryBudget::Bytes(128 * LIMIT))
            .build()?,
    )?;
    let cf = engine.get_column_family("default").unwrap();
    let mut writer = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    let keys: Vec<_> = (0..128_u8).map(|index| [index]).collect();
    for &[index] in &keys {
        writer.put(vec![index], vec![index; VALUE_BYTES], None)?;
    }
    writer.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let keys: Vec<_> = keys.iter().map(<[u8; 1]>::as_slice).collect();
    let reader = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

    // Act
    let whole = reader.batch_get(&keys)?;
    let mut offset = 0;
    while offset < keys.len() {
        let page = reader.batch_get_bounded(&keys[offset..], LIMIT)?;

        // Assert
        assert_eq!(page.len(), LIMIT / VALUE_BYTES);
        assert_eq!(page.iter().flatten().map(Bytes::len).sum::<usize>(), LIMIT);
        assert_eq!(page, whole[offset..offset + page.len()]);
        offset += page.len();
    }
    assert_eq!(offset, keys.len());
    drop(reader);
    engine.shutdown(Duration::from_secs(5))
}

#[test]
fn should_read_little_past_the_limit_when_large_values_follow_small_ones() -> MidgeResult<()> {
    // Arrange: each large value fills a block of its own.
    const LARGE: usize = 64 * 1024;
    const LIMIT: usize = 1024 * 1024;
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .memory_budget(MemoryBudget::Bytes(128 * LIMIT))
            .build()?,
    )?;
    let cf = engine.get_column_family("default").unwrap();
    let mut writer = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    let keys: Vec<_> = (0..128_u8).map(|index| [index]).collect();
    for &[index] in &keys {
        let bytes = if index < 8 { 1 } else { LARGE };
        writer.put(vec![index], vec![index; bytes], None)?;
    }
    writer.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let keys: Vec<_> = keys.iter().map(<[u8; 1]>::as_slice).collect();
    let reader = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    let before = engine.metrics().get_read_amp_metrics()?.blocks_read_total;

    // Act
    let page = reader.batch_get_bounded(&keys, LIMIT)?;

    // Assert: 8 small values, and 15 large ones in the bytes that are left.
    let blocks = engine.metrics().get_read_amp_metrics()?.blocks_read_total - before;
    assert_eq!(page.len(), 8 + 15);
    // A read counts its index page and its data page, and the group after the
    // small values has at most 32 keys.
    assert!(blocks <= 2 * (8 + 32), "{blocks} blocks");
    drop(reader);
    engine.shutdown(Duration::from_secs(5))
}

#[test]
fn should_preserve_bounded_batch_prefix_when_keys_repeat_or_are_missing() -> MidgeResult<()> {
    // Arrange
    let engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let mut writer = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    writer.put(b"large".to_vec(), b"0123456789".to_vec(), None)?;
    writer.put(b"removed".to_vec(), b"hidden".to_vec(), None)?;
    writer.put(b"empty".to_vec(), Vec::new(), None)?;
    writer.commit(WriteOptions::strict())?;
    let mut reader = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    reader.put(b"own".to_vec(), b"abc".to_vec(), None)?;
    reader.delete(b"removed".to_vec())?;
    let keys: [&[u8]; 7] = [
        b"missing", b"own", b"large", b"removed", b"empty", b"own", b"own",
    ];
    let own = Some(Bytes::from_static(b"abc"));

    // Act
    let before_large = TransactionApi::batch_get_bounded(&reader, &keys, 5)?;
    let oversized = reader.batch_get_bounded(&keys[before_large.len()..], 5)?;
    let after_large = reader.batch_get_bounded(&keys[before_large.len() + oversized.len()..], 7)?;

    // Assert
    assert_eq!(before_large, [None, own.clone()]);
    assert_eq!(oversized, [Some(Bytes::from_static(b"0123456789"))]);
    assert_eq!(
        after_large,
        [None, Some(Bytes::new()), own.clone(), own.clone()]
    );
    for limit in [5, 0] {
        assert_eq!(
            reader.batch_get_bounded(&keys[5..], limit)?.as_slice(),
            std::slice::from_ref(&own)
        );
    }
    assert_eq!(reader.batch_get_bounded(&keys, 0)?, [None]);
    assert_eq!(reader.batch_get_bounded(&[], 0)?, [] as [Option<Bytes>; 0]);
    reader.rollback()?;

    let erased = ErasedEngine::new(engine);
    let mut erased_reader = DynEngine::begin_tx(&erased, 0, TransactionMode::ReadWrite)?;
    erased_reader.put(b"own".to_vec(), b"abc".to_vec(), None)?;
    assert_eq!(erased_reader.batch_get_bounded(&keys, 5)?, [None, own]);
    erased_reader.rollback()
}

#[test]
fn should_cut_a_bounded_batch_at_the_same_row_when_value_sizes_vary() -> MidgeResult<()> {
    // Arrange: sizes that mislead a guess from earlier rows, missing rows,
    // repeated keys and unsorted input.
    let engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let mut writer = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let size = |index: u16| match index % 7 {
        0 => 0,
        1..=4 => 1 + usize::from(index % 5),
        5 => 300,
        _ => 5_000,
    };
    for index in (0..400_u16).filter(|index| index % 11 != 0) {
        writer.put(index.to_be_bytes().to_vec(), vec![7; size(index)], None)?;
    }
    writer.commit(WriteOptions::strict())?;
    let keys: Vec<_> = (0..600_u32)
        .map(|n| u16::try_from(n * 37 % 450).unwrap().to_be_bytes())
        .collect();
    let keys: Vec<_> = keys.iter().map(<[u8; 2]>::as_slice).collect();
    let reader = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let all = scalar(&reader, &keys)?;

    for limit in [0, 1, 7, 300, 5_000, 20_000, 400_000, usize::MAX] {
        for start in [0, 1, 250, 599] {
            // Act
            let prefix = reader.batch_get_bounded(&keys[start..], limit)?;

            // Assert: the row-by-row rule decides where the prefix ends.
            let mut used = 0_usize;
            let mut expected = 0;
            for value in &all[start..] {
                let bytes = value.as_ref().map_or(0, Bytes::len);
                if expected != 0 && (used >= limit || used + bytes > limit) {
                    break;
                }
                used += bytes;
                expected += 1;
            }
            assert_eq!(prefix, all[start..start + expected], "{limit} {start}");
        }
    }
    Ok(())
}

fn scalar(tx: &Transaction, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
    keys.iter().map(|key| tx.get(key)).collect()
}

/// Small values say nothing about the size of the values after them.
#[test]
fn should_return_the_prefix_when_large_values_follow_small_ones_in_little_memory() -> MidgeResult<()>
{
    const LARGE: usize = 512 * 1024;
    // Arrange: all the large values together exceed the memory budget.
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(dir.path())
            .memory_budget(cntryl_midge::MemoryBudget::Bytes(32 * 1024 * 1024))
            .build()?,
    )?;
    let cf = engine.get_column_family("default").unwrap();
    for key in 0..128_u8 {
        let value = vec![key; if key < 16 { 1 } else { LARGE }];
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        tx.put(vec![key], value, None)?;
        tx.commit(WriteOptions::strict())?;
        if key % 8 == 7 {
            engine.flush_cf(&cf)?;
        }
    }
    let keys: Vec<u8> = (0..128).collect();
    let keys: Vec<_> = keys.chunks(1).collect();
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

    // Act
    let values = tx.batch_get_bounded(&keys, 4 * LARGE)?;

    // Assert: 16 small values and the large ones that fit beside them.
    assert_eq!(values.len(), 16 + 3);
    for (key, value) in (0_u8..).zip(&values) {
        assert_eq!(value.as_ref().unwrap()[0], key);
    }
    Ok(())
}
