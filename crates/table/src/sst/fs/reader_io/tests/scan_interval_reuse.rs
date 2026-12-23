//! Guards for the streaming scan's per-interval decoding: restart-directory
//! corruption must fail the scan cursor in both directions, and decoder state
//! carried between intervals and blocks must not leak into the rows returned
//! or the data budget.

use super::*;
use crate::sst::data_block::DataBlockLayout;

fn write_sst(
    directory: &tempfile::TempDir,
    name: &str,
    block_size: usize,
    keys: &[Vec<u8>],
) -> MidgeResult<SstFileIo> {
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(fs.clone(), block_size);
    let mut writer = factory.create()?;
    for (index, key) in keys.iter().enumerate() {
        let value = format!("value-{index}");
        writer.add_sorted_with_meta(
            key,
            Some(value.as_bytes()),
            index as u64 + 1,
            EntryType::Put,
            None,
        )?;
    }
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join(name))?;
    SstFileIo::open(name, fs)
}

fn unique_keys(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| format!("restart/{index:04}").into_bytes())
        .collect()
}

/// Keys whose lengths alternate between long and short, so a key rebuilt from
/// the wrong shared prefix of its predecessor shows up as a wrong row.
fn mixed_length_keys(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| {
            let mut key = format!("mixed/{index:04}").into_bytes();
            if index % 3 == 0 {
                key.resize(key.len() + 40 + index % 7, b'z');
            }
            key
        })
        .collect()
}

fn walk_cursor(block: &Bytes, reverse: bool) -> MidgeResult<usize> {
    let mut cursor = BlockEntryCursor::new(
        block.clone(),
        SST_FORMAT_V5,
        reverse,
        None,
        super::state::ScanIntervalScratch::default(),
    )?;
    let mut rows = 0;
    while cursor.next()?.is_some() {
        rows += 1;
    }
    Ok(rows)
}

fn with_restart_word(block: &Bytes, restart: usize, word: u32) -> Bytes {
    let layout = DataBlockLayout::read(block).expect("valid fixture block");
    let mut bytes = block.to_vec();
    let at = layout.data_end + restart * 4;
    bytes[at..at + 4].copy_from_slice(&word.to_le_bytes());
    Bytes::from(bytes)
}

#[test]
fn should_fail_scan_cursor_in_both_directions_when_restart_directory_is_corrupt() -> MidgeResult<()>
{
    // Arrange: one block of 512 unique keys, 32 restart intervals.
    let directory = tempfile::tempdir()?;
    let reader = write_sst(&directory, "guards.sst", 64 * 1024, &unique_keys(512))?;
    let index = reader.index_entries()?;
    assert_eq!(index.len(), 1);
    let block = reader.read_block(&index.handle(0))?;
    let layout = DataBlockLayout::read(&block)?;
    let offset = |restart: usize| {
        u32::try_from(layout.restart(restart).expect("fixture restart").0)
            .expect("offset fits in a restart word")
    };
    let corrupt = [
        (
            "entry crosses the restart",
            with_restart_word(&block, 1, offset(1) - 1),
        ),
        (
            "restart inside an entry",
            with_restart_word(&block, 1, offset(1) + 1),
        ),
        (
            "restart repeats its predecessor",
            with_restart_word(&block, 2, offset(1)),
        ),
        (
            "restart runs backwards",
            with_restart_word(&block, 2, offset(1) - 1),
        ),
        (
            "restart past the data",
            with_restart_word(&block, 31, u32::try_from(layout.data_end).unwrap()),
        ),
    ];
    assert_eq!(walk_cursor(&block, false)?, 512);
    assert_eq!(walk_cursor(&block, true)?, 512);

    for (case, block) in corrupt {
        for reverse in [false, true] {
            // Act
            let result = walk_cursor(&block, reverse);

            // Assert
            assert!(
                matches!(result, Err(MidgeError::Corruption(_))),
                "{case}, reverse={reverse}: {result:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn should_return_exact_rows_when_scan_crosses_intervals_and_blocks_with_mixed_key_lengths(
) -> MidgeResult<()> {
    // Arrange: small blocks, so the scan crosses many blocks and intervals.
    let directory = tempfile::tempdir()?;
    let keys = mixed_length_keys(400);
    let reader = Arc::new(write_sst(&directory, "mixed.sst", 1024, &keys)?);
    assert!(reader.index_entries()?.len() >= 3);
    let ranges: [(Option<usize>, Option<usize>); 4] = [
        (None, None),
        (Some(37), Some(301)),
        (Some(0), Some(1)),
        (Some(250), None),
    ];

    for (start, end) in ranges {
        for reverse in [false, true] {
            // Act
            let rows: Vec<_> = reader
                .state_scan(
                    start.map(|index| keys[index].clone()),
                    end.map(|index| keys[index].clone()),
                    reverse,
                    u64::MAX,
                    0,
                )
                .collect::<MidgeResult<_>>()?;

            // Assert
            let mut expected: Vec<usize> =
                (start.unwrap_or(0)..end.unwrap_or(keys.len())).collect();
            if reverse {
                expected.reverse();
            }
            let actual: Vec<_> = rows.iter().map(|(key, _)| key.to_vec()).collect();
            let wanted: Vec<_> = expected.iter().map(|&index| keys[index].clone()).collect();
            assert_eq!(
                actual, wanted,
                "start={start:?} end={end:?} reverse={reverse}"
            );
            for ((_, state), index) in rows.iter().zip(&expected) {
                let value = format!("value-{index}");
                assert!(
                    matches!(state, KeyState::Value(found, seq, None, _)
                        if found.as_ref() == value.as_bytes() && *seq == *index as u64 + 1),
                    "row {index}: {state:?}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn should_release_scan_data_budget_when_cursor_is_dropped() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let keys = mixed_length_keys(400);
    let budget = ResourceBudget::new(16 * 1024 * 1024);
    let reader = Arc::new(
        write_sst(&directory, "budget.sst", 1024, &keys)?.with_data_budget(budget.clone()),
    );

    for reverse in [false, true] {
        // Act: hold some rows past the scan, then drop everything.
        let mut scan = reader.state_scan(None, None, reverse, u64::MAX, 0);
        let held: Vec<_> = scan.by_ref().take(150).collect::<MidgeResult<_>>()?;
        assert!(budget.used() > 0, "a live scan holds data budget");
        drop(scan);
        drop(held);

        // Assert
        assert_eq!(budget.used(), 0, "reverse={reverse}");
    }
    Ok(())
}

fn walk_carried(
    block: &Bytes,
    budget: &ResourceBudget,
    scratch: super::state::ScanIntervalScratch,
) -> (usize, MidgeResult<()>, super::state::ScanIntervalScratch) {
    let mut cursor = match BlockEntryCursor::new(
        block.clone(),
        SST_FORMAT_V5,
        false,
        Some(budget.clone().into()),
        scratch,
    ) {
        Ok(cursor) => cursor,
        Err(error) => return (0, Err(error), super::state::ScanIntervalScratch::default()),
    };
    let mut rows = 0;
    loop {
        match cursor.next() {
            Ok(Some(_)) => rows += 1,
            Ok(None) => return (rows, Ok(()), cursor.into_scratch()),
            Err(error) => return (rows, Err(error), cursor.into_scratch()),
        }
    }
}

#[test]
fn should_fail_closed_when_carried_scratch_meets_a_later_corrupt_block() -> MidgeResult<()> {
    // Arrange: two blocks of one SST; the second has a repeated restart.
    let directory = tempfile::tempdir()?;
    let reader = write_sst(&directory, "two.sst", 1024, &mixed_length_keys(400))?;
    let index = reader.index_entries()?;
    let first = reader.read_block(&index.handle(0))?;
    let second = reader.read_block(&index.handle(1))?;
    let layout = DataBlockLayout::read(&second)?;
    assert!(layout.restart_count >= 3);
    let repeated = u32::try_from(layout.restart(1)?.0).expect("offset fits");
    let corrupt = with_restart_word(&second, 2, repeated);
    let budget = ResourceBudget::new(16 * 1024 * 1024);

    // Act
    let (first_rows, first_result, scratch) = walk_carried(
        &first,
        &budget,
        super::state::ScanIntervalScratch::default(),
    );
    let (good_rows, good_result, _) = walk_carried(
        &second,
        &budget,
        super::state::ScanIntervalScratch::default(),
    );
    let (corrupt_rows, corrupt_result, scratch) = walk_carried(&corrupt, &budget, scratch);
    drop(scratch);

    // Assert: the carried scratch decodes the valid prefix, then fails closed.
    first_result?;
    good_result?;
    assert!(first_rows > 0);
    // Restarts 1 and 2 share an offset: interval 1 is empty, so only
    // interval 0 decodes.
    assert_eq!(corrupt_rows, crate::sst::data_block::RESTART_INTERVAL);
    assert!(good_rows > corrupt_rows);
    assert!(
        matches!(corrupt_result, Err(MidgeError::Corruption(_))),
        "{corrupt_result:?}"
    );
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_hold_constant_scratch_budget_when_carried_across_many_blocks() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let keys = mixed_length_keys(2000);
    let longest = keys.iter().map(Vec::len).max().expect("keys");
    let reader = write_sst(&directory, "many.sst", 1024, &keys)?;
    let index = reader.index_entries()?;
    assert!(index.len() >= 8, "blocks={}", index.len());
    let budget = ResourceBudget::new(16 * 1024 * 1024);
    let mut scratch = super::state::ScanIntervalScratch::default();
    let mut carried = Vec::new();

    // Act: only the scratch outlives each block's walk.
    for block in 0..index.len() {
        let (rows, result, next) =
            walk_carried(&reader.read_block(&index.handle(block))?, &budget, scratch);
        result?;
        assert!(rows > 0);
        scratch = next;
        carried.push(budget.used());
    }

    // Assert: the carried charge does not grow with the blocks walked.
    let ceiling = carried[0] + longest;
    assert!(
        carried.iter().all(|&used| used <= ceiling),
        "carried budget grew: first={} ceiling={ceiling} all={carried:?}",
        carried[0]
    );
    drop(scratch);
    assert_eq!(budget.used(), 0);
    Ok(())
}

fn reverse_keys(
    block: &Bytes,
    scratch: super::state::ScanIntervalScratch,
) -> MidgeResult<(Vec<Vec<u8>>, super::state::ScanIntervalScratch)> {
    let mut cursor = BlockEntryCursor::new(block.clone(), SST_FORMAT_V5, true, None, scratch)?;
    let mut keys = Vec::new();
    while let Some(entry) = cursor.next()? {
        keys.push(entry.key.to_vec());
    }
    Ok((keys, cursor.into_scratch()))
}

#[test]
fn should_reverse_scan_exact_rows_when_scratch_moves_to_a_block_with_two_restarts(
) -> MidgeResult<()> {
    // Arrange: block A (short keys) ends its reverse walk on interval 0,
    // leaving its restart 1 offset cached; block B (long keys) has two
    // restarts, and its restart 1 lies past A's, so a stale cached offset
    // would fall inside a valid entry of B.
    let directory = tempfile::tempdir()?;
    let long: Vec<Vec<u8>> = (0..20)
        .map(|index| {
            let mut key = format!("b/{index:04}").into_bytes();
            key.resize(60, b'x');
            key
        })
        .collect();
    let short: Vec<Vec<u8>> = (0..64)
        .map(|index| format!("a/{index:02}").into_bytes())
        .collect();
    let first = write_sst(&directory, "short.sst", 64 * 1024, &short)?;
    let second = write_sst(&directory, "long.sst", 64 * 1024, &long)?;
    let block_a = first.read_block(&first.index_entries()?.handle(0))?;
    let block_b = second.read_block(&second.index_entries()?.handle(0))?;
    let layout_a = DataBlockLayout::read(&block_a)?;
    let layout_b = DataBlockLayout::read(&block_b)?;
    assert_eq!(layout_b.restart_count, 2);
    assert!(layout_a.restart(1)?.0 < layout_b.restart(1)?.0);

    // Act
    let (_, scratch) = reverse_keys(&block_a, super::state::ScanIntervalScratch::default())?;
    let (keys, _) = reverse_keys(&block_b, scratch)?;

    // Assert
    let mut expected = long;
    expected.reverse();
    assert_eq!(keys, expected);
    Ok(())
}
