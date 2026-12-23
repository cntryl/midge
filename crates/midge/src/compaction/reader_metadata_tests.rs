//! Compaction outputs stay small enough for the memory of their readers.
use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_table::sst::fs::SstFileIo;
use cntryl_midge_table::sst::traits::{DynSstWriter, SstStateReader as _};
use cntryl_midge_table::sst::{FsSstFactoryIo, SstFactory as _};

const LIMIT: usize = 16 * 1024;

/// What the readers of one compaction output get.
struct Output {
    metadata_bytes: usize,
    points: usize,
    range_sequences: Vec<u64>,
}

/// Compact the file that `write` fills and open every output with `memory`.
fn compact(
    memory: usize,
    write: impl FnOnce(&mut dyn DynSstWriter) -> MidgeResult<()>,
) -> MidgeResult<Vec<Output>> {
    let directory = tempfile::tempdir()?;
    let fs = std::sync::Arc::new(
        cntryl_midge_core::io::RealFs::new(directory.path())
            .map_err(cntryl_midge_core::io::FsError::into_midge)?,
    );
    let factory = FsSstFactoryIo::new(fs, 4096).with_reader_metadata_limit(Some(LIMIT));
    let mut writer = factory.create()?;
    write(writer.as_mut())?;
    writer.finish_to_path(&directory.path().join("input.sst"))?;
    let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(100);
    plan.add_test_source("input.sst");
    plan.target_sst_size = 64 * 1024 * 1024;

    let names =
        execute_compaction_with_output_sink(&plan, &factory, directory.path(), None, None, None)?;

    names
        .iter()
        .map(|name| {
            let reader = SstFileIo::open_for_compaction(
                name,
                factory.output_fs(),
                ResourceBudget::new(memory),
            )?;
            Ok(Output {
                metadata_bytes: reader.metadata_bytes(),
                points: reader.scan_range_state(None, None)?.len(),
                range_sequences: reader
                    .range_tombstones_ref()
                    .iter()
                    .map(|range| range.seq)
                    .collect(),
            })
        })
        .collect()
}

#[test]
fn should_start_a_new_file_when_small_entries_fill_the_metadata_of_a_reader() -> MidgeResult<()> {
    // Arrange: entries without a value, whose filter is large for their size.
    const ENTRIES: u32 = 40_000;

    // Act
    let outputs = compact(4 * LIMIT, |writer| {
        (0..ENTRIES).try_for_each(|index| {
            writer.add_with_meta(&index.to_be_bytes(), Some(b""), 1, EntryType::Put, None)
        })
    })?;

    // Assert: every file keeps its filter within the limit, and only the last
    // one may be small.
    assert!(outputs.len() >= 2, "{} output(s)", outputs.len());
    let points: usize = outputs.iter().map(|output| output.points).sum();
    assert_eq!(points, ENTRIES as usize);
    for output in &outputs {
        assert!(
            output.metadata_bytes <= 2 * LIMIT,
            "{}",
            output.metadata_bytes
        );
    }
    for output in &outputs[..outputs.len() - 1] {
        assert!(
            output.metadata_bytes >= LIMIT / 2,
            "{}",
            output.metadata_bytes
        );
    }
    Ok(())
}

#[test]
fn should_start_a_new_file_when_range_deletes_follow_a_point() -> MidgeResult<()> {
    // Arrange: one point, then ranges only. No later point can end the file.
    const RANGES: u32 = 1_000;

    // Act
    let outputs = compact(4 * LIMIT, |writer| {
        writer.add_with_meta(b"", Some(b"value"), 1, EntryType::Put, None)?;
        (0..RANGES).try_for_each(|index| {
            let start = (index * 2).to_be_bytes();
            let end = (index * 2 + 1).to_be_bytes();
            writer.add_range_tombstone(&start, &end, u64::from(index) + 2)
        })
    })?;

    // Assert: no range is lost or doubled.
    assert!(outputs.len() >= 2, "{} output(s)", outputs.len());
    let sequences: Vec<u64> = outputs
        .iter()
        .flat_map(|output| output.range_sequences.iter().copied())
        .collect();
    assert_eq!(sequences, (2..u64::from(RANGES) + 2).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn should_not_copy_ranges_into_many_files_when_all_of_them_overlap() -> MidgeResult<()> {
    // Arrange: every range contains the next one, so no key splits them.
    const RANGES: u32 = 2_000;

    // Act
    let outputs = compact(1024 * 1024, |writer| {
        (0..RANGES).try_for_each(|index| {
            let start = index.to_be_bytes();
            let end = (10 * RANGES - index).to_be_bytes();
            writer.add_range_tombstone(&start, &end, u64::from(index) + 1)
        })
    });

    // Assert: a split carries the open ranges over, so the files together may
    // hold a small multiple of them, but not one copy for each file.
    let copies: usize = outputs?
        .iter()
        .map(|output| output.range_sequences.len())
        .sum();
    assert!(copies >= RANGES as usize);
    assert!(copies <= 4 * RANGES as usize, "{copies} copies");
    Ok(())
}
