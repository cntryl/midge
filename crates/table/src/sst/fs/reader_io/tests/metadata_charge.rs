use super::*;
use crate::sst::read_memory::{IdleReadMemory, ReadMemory, ReadShare};
use cntryl_midge_core::common::resource_budget::ResourceBudget;

const KEYS: u64 = 50_000;

fn write_metadata_heavy_sst(directory: &tempfile::TempDir) -> MidgeResult<()> {
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(fs, 4096);
    let mut writer = factory.create()?;
    for index in 0..KEYS {
        writer.add_sorted_with_meta(
            format!("tenant/{:04}/key/{index:08}", index / 7_000).as_bytes(),
            Some(&index.to_le_bytes().repeat(4)),
            index + 1,
            EntryType::Put,
            None,
        )?;
    }
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join("metadata.sst"))
}

#[test]
fn should_load_only_the_point_partitions_touched_by_lookups() -> MidgeResult<()> {
    use super::point_layout;

    // Arrange
    let directory = tempfile::tempdir()?;
    write_metadata_heavy_sst(&directory)?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let source = SstFileIo::open("metadata.sst", fs.clone())?;
    point_layout::repack(&source, "metadata.trial")?;
    let reader = point_layout::PartitionedReader::open("metadata.trial", fs)?;
    let on_open = reader.loaded_metadata_bytes();

    // Act
    let first = reader.get(b"tenant/0000/key/00000000", u64::MAX)?;
    let after_first = reader.loaded_metadata_bytes();
    let last = reader.get(b"tenant/0007/key/00049999", u64::MAX)?;

    // Assert
    assert_eq!(
        first.0,
        source
            .get_raw_state_at_with_stats(b"tenant/0000/key/00000000", u64::MAX)?
            .0
    );
    assert_eq!(
        last.0,
        source
            .get_raw_state_at_with_stats(b"tenant/0007/key/00049999", u64::MAX)?
            .0
    );
    assert!(on_open < after_first);
    assert!(after_first < reader.loaded_metadata_bytes());
    assert!(reader.loaded_metadata_bytes() < point_layout::v5_metadata_bytes(&source)?);
    assert_eq!(
        reader.get(b"tenant/0003/key/00025000a", u64::MAX)?.0,
        KeyState::Absent
    );
    Ok(())
}

/// Bytes the reader's parsed metadata structures actually keep allocated.
fn retained_footprint(reader: &SstFileIo) -> MidgeResult<usize> {
    Ok(reader.index_entries()?.retained_bytes()
        + reader
            .block_bloom_filter
            .as_ref()
            .map_or(0, crate::sst::bloom::BlockBloomFilter::memory_usage)
        + reader
            .trie_reader
            .as_ref()
            .map_or(0, |trie| trie.memory_usage()))
}

struct NoIdleReads;

impl IdleReadMemory for NoIdleReads {
    fn idle_bytes(&self, _kind: ReadShare) -> usize {
        0
    }

    fn evict(&self, _kind: ReadShare) -> Option<usize> {
        None
    }
}

#[test]
fn should_not_cache_an_index_when_its_lease_borrows_engine_memory() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    write_metadata_heavy_sst(&directory)?;
    let root = ResourceBudget::new(2 * 1024 * 1024);
    let pool = root.child(8 * 1024);
    let overflow = root.child(root.limit());
    let idle: Arc<dyn IdleReadMemory> = Arc::new(NoIdleReads);
    let memory = ReadMemory::new(
        ReadShare::Metadata,
        pool.child(pool.limit()),
        pool,
        Some(overflow),
        Arc::downgrade(&idle),
    );
    let reader = SstFileIo::open_for_read(
        "metadata.sst",
        cntryl_midge_core::io::real::test_root(directory.path()),
        memory,
    )?;
    let base = root.used();
    assert!(reader.index_entries.load_full().is_none());
    assert!(reader.trie_reader.is_none());
    assert!(reader.block_bloom_filter.is_none());
    assert!(reader.range_tombstone_index.is_none());

    // Act
    let index = reader.index_entries()?;

    // Assert: the caller owns its borrowed lease, and the reader cache does
    // not pin engine overflow after the point lookup completes.
    assert!(root.used() > base);
    assert!(reader.index_entries.load_full().is_none());
    drop(index);
    assert_eq!(root.used(), base);
    Ok(())
}

#[test]
fn should_charge_retained_metadata_near_its_footprint_after_index_load() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    write_metadata_heavy_sst(&directory)?;
    let budget = ResourceBudget::new(1 << 30);

    // Act
    let reader = SstFileIo::open_for_compaction(
        "metadata.sst",
        cntryl_midge_core::io::real::test_root(directory.path()),
        budget.clone(),
    )?;
    let footprint = retained_footprint(&reader)?;
    let charged = budget.used();
    drop(reader);

    // Assert: never under-charged, and within a quarter plus fixed overhead.
    assert!(
        footprint > 16 * 1024,
        "fixture metadata is {footprint} bytes"
    );
    assert!(
        charged >= footprint,
        "charged {charged} < footprint {footprint}"
    );
    assert!(
        charged <= footprint + footprint / 4 + 8192,
        "charged {charged} for a {footprint}-byte footprint"
    );
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_admit_readers_sized_by_their_footprint_when_one_pool_serves_many() -> MidgeResult<()> {
    // Arrange: one SST opened by many independent readers.
    let directory = tempfile::tempdir()?;
    write_metadata_heavy_sst(&directory)?;
    let probe = SstFileIo::open(
        "metadata.sst",
        cntryl_midge_core::io::real::test_root(directory.path()),
    )?;
    let footprint = retained_footprint(&probe)?;
    drop(probe);
    let per_reader = footprint + footprint / 4 + 8192;
    let readers = 8;
    // Headroom for the last open's transient decode reservation.
    let budget = ResourceBudget::new(per_reader * readers + footprint * 4);

    // Act
    let mut opened = Vec::new();
    for _ in 0..readers {
        opened.push(SstFileIo::open_for_compaction(
            "metadata.sst",
            cntryl_midge_core::io::real::test_root(directory.path()),
            budget.clone(),
        )?);
    }

    // Assert
    assert_eq!(opened.len(), readers);
    for reader in &opened {
        assert_eq!(
            reader
                .get_raw_state_at_with_stats(b"tenant/0000/key/00000010", u64::MAX)?
                .0,
            KeyState::Value(
                Bytes::from(10_u64.to_le_bytes().repeat(4)),
                11,
                None,
                EntryType::Put
            )
        );
    }
    drop(opened);
    assert_eq!(budget.used(), 0);
    Ok(())
}
