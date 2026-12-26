//! A scan that bypasses cache insertion opens with one block read, warms the
//! cache for that block only, and grows its readahead as it streams.

use super::*;

/// About 130 data blocks of 4 KiB: more than one maximum readahead window.
const KEY_COUNT: usize = 2_000;

fn key(index: usize) -> Vec<u8> {
    format!("key_{index:06}").into_bytes()
}

/// Incompressible 256-byte values, so blocks keep their size on disk.
fn value(index: usize) -> Vec<u8> {
    let mut state = u64::try_from(index)
        .unwrap_or(u64::MAX)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        | 1;
    (0..256)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn write_streaming_sst(temp_dir: &tempfile::TempDir, name: &str) -> MidgeResult<()> {
    let fs =
        Arc::new(cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?);
    let mut writer = crate::sst::FsSstFactoryIo::new(fs, 4096).create()?;
    for index in 0..KEY_COUNT {
        let sequence = u64::try_from(index + 1).unwrap_or(u64::MAX);
        writer.add_with_meta(
            &key(index),
            Some(&value(index)),
            sequence,
            EntryType::Put,
            None,
        )?;
    }
    crate::sst::fs::finish_writer_to_path(writer, &temp_dir.path().join(name))
}

fn open_cached_counting_reader(
    temp_dir: &tempfile::TempDir,
    name: &str,
) -> MidgeResult<(Arc<CountingFs>, Arc<SstFileIo>)> {
    let (counting_fs, reader) = open_counting_reader(temp_dir, name)?;
    let cache = Arc::new(crate::sst::cache::BlockCache::new_default(8 * 1024 * 1024));
    Ok((counting_fs, Arc::new(reader.with_block_cache(cache, 7))))
}

/// Reads inside the data-block region; a reverse window may start mid-block.
fn block_region_reads(
    reads: &[(u64, u64)],
    index: &super::block_index::BlockIndex,
) -> Vec<(u64, u64)> {
    let last = index.handle(index.len() - 1);
    let region_end = last.offset + last.size;
    reads
        .iter()
        .copied()
        .filter(|(offset, _)| *offset < region_end)
        .collect()
}

fn bypass_scan(reader: &Arc<SstFileIo>, reverse: bool) -> SstStateScan {
    reader.raw_state_scan(None, None, reverse, u64::MAX, CacheFill::Bypass)
}

#[test]
fn should_release_full_index_after_planning_a_bounded_scan() -> MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir()?;
    write_streaming_sst(&temp_dir, "ephemeral-index.sst")?;
    let fs =
        Arc::new(cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?);
    let reader = Arc::new(SstFileIo::open_for_compaction(
        "ephemeral-index.sst",
        fs,
        ResourceBudget::new(2 * 1024 * 1024),
    )?);
    assert!(reader.index_entries.load_full().is_none());
    let mut scan = bypass_scan(&reader, false);

    // Act
    assert!(scan.next().transpose()?.is_some());

    // Assert: the cursor keeps only handles, so the full BlockIndex does not
    // become a long-lived reader-cache charge.
    assert!(reader.index_entries.load_full().is_none());
    Ok(())
}

#[test]
fn should_read_only_the_seek_block_given_bypass_scan_when_taking_first_row() -> MidgeResult<()> {
    for reverse in [false, true] {
        // Arrange
        let temp_dir = tempfile::tempdir()?;
        write_streaming_sst(&temp_dir, "first-row.sst")?;
        let (counting_fs, reader) = open_cached_counting_reader(&temp_dir, "first-row.sst")?;
        let index = reader.index_entries()?;
        let seek_block = if reverse {
            index.handle(index.len() - 1)
        } else {
            index.handle(0)
        };
        counting_fs.clear_reads();

        // Act
        let first = bypass_scan(&reader, reverse).next().transpose()?;

        // Assert
        assert!(first.is_some(), "scan returned no row (reverse={reverse})");
        assert_eq!(
            block_region_reads(&counting_fs.reads(), &index),
            vec![(seek_block.offset, seek_block.size)],
            "opening the scan read more than its seek block (reverse={reverse})"
        );
    }
    Ok(())
}

#[test]
fn should_serve_reopened_scan_from_cache_given_bypass_scan_when_scan_completed() -> MidgeResult<()>
{
    // Arrange: one complete pass over every block.
    let temp_dir = tempfile::tempdir()?;
    write_streaming_sst(&temp_dir, "reopen.sst")?;
    let (counting_fs, reader) = open_cached_counting_reader(&temp_dir, "reopen.sst")?;
    let index = reader.index_entries()?;
    let rows = bypass_scan(&reader, false).collect::<MidgeResult<Vec<_>>>()?;
    assert_eq!(rows.len(), KEY_COUNT);
    counting_fs.clear_reads();

    // Act
    let reopened = bypass_scan(&reader, false).next().transpose()?;
    let reopen_reads = block_region_reads(&counting_fs.reads(), &index);
    let last_key = key(KEY_COUNT - 1);
    let tail = reader.get_state_at(&last_key, u64::MAX)?;
    let tail_reads = block_region_reads(&counting_fs.reads(), &index);

    // Assert: the seek block was cached; the blocks streamed past were not.
    assert!(reopened.is_some());
    assert!(
        reopen_reads.is_empty(),
        "reopened scan read {reopen_reads:?} instead of its cached seek block"
    );
    assert!(matches!(tail, KeyState::Value(..)));
    assert_eq!(
        tail_reads.len(),
        1,
        "the scan inserted a streamed block into the cache"
    );
    Ok(())
}

#[test]
fn should_grow_readahead_to_its_limit_given_bypass_scan_when_streaming() -> MidgeResult<()> {
    for reverse in [false, true] {
        // Arrange
        let temp_dir = tempfile::tempdir()?;
        write_streaming_sst(&temp_dir, "stream.sst")?;
        let (counting_fs, reader) = open_cached_counting_reader(&temp_dir, "stream.sst")?;
        let index = reader.index_entries()?;
        counting_fs.clear_reads();

        // Act
        let rows = bypass_scan(&reader, reverse).collect::<MidgeResult<Vec<_>>>()?;

        // Assert: every row once; read sizes never shrink before the final
        // clipped window, top out at the limit, and stay far below one read
        // per block.
        assert_eq!(rows.len(), KEY_COUNT, "reverse={reverse}");
        let lengths = block_region_reads(&counting_fs.reads(), &index)
            .into_iter()
            .map(|(_, len)| len)
            .collect::<Vec<_>>();
        let unclipped = &lengths[..lengths.len() - 1];
        assert!(
            unclipped.windows(2).all(|pair| pair[0] <= pair[1]),
            "readahead shrank mid-scan: {lengths:?} (reverse={reverse})"
        );
        assert_eq!(
            lengths.iter().max().copied(),
            Some(super::super::index::READAHEAD_BYTES),
            "readahead never reached its limit: {lengths:?} (reverse={reverse})"
        );
        assert!(
            lengths.len() * 8 < index.len(),
            "{} reads for {} blocks (reverse={reverse})",
            lengths.len(),
            index.len()
        );
    }
    Ok(())
}
