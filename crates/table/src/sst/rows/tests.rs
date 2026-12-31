//! Data page grammar guards: restart directory corruption, version runs that
//! cross restarts, and decoder state carried between intervals and pages.

use super::*;
use crate::sst::data_block::{DataBlockLayout, CONTINUED_KEY, RESTART_INTERVAL};
use crate::sst::page::{PageBuilder, PendingEntry};
use cntryl_midge_core::common::resource_budget::ResourceBudget;

fn row(key: &[u8], sequence: u64, value: Option<&[u8]>) -> PendingEntry {
    PendingEntry {
        key: key.to_vec(),
        value: value.map(<[u8]>::to_vec),
        sequence,
        op_type: if value.is_some() {
            EntryType::Put
        } else {
            EntryType::Delete
        },
        expiration: None,
    }
}

/// The pages the writer cuts for `rows`.
fn pages(page_bytes: usize, rows: impl IntoIterator<Item = PendingEntry>) -> Vec<Bytes> {
    let mut builder = PageBuilder::new();
    let mut pages = Vec::new();
    for row in rows {
        builder
            .append_row(&row, page_bytes, |builder, _| {
                builder.drain_page(|data, _, _| {
                    pages.push(Bytes::copy_from_slice(data));
                    Ok(())
                })
            })
            .expect("append row");
    }
    builder
        .drain_page(|data, _, _| {
            pages.push(Bytes::copy_from_slice(data));
            Ok(())
        })
        .expect("last page");
    pages
}

fn one_page(rows: impl IntoIterator<Item = PendingEntry>) -> Bytes {
    let mut pages = pages(64 * 1024, rows);
    assert_eq!(pages.len(), 1);
    pages.remove(0)
}

fn put_rows(keys: &[Vec<u8>]) -> impl Iterator<Item = PendingEntry> + '_ {
    keys.iter()
        .zip(1_u64..)
        .map(|(key, sequence)| row(key, sequence, Some(b"value")))
}

fn unique_keys(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| format!("restart/{index:04}").into_bytes())
        .collect()
}

/// Keys whose lengths alternate, so a key rebuilt from the wrong shared
/// prefix of its predecessor shows up as a wrong row.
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

fn point(page: &Bytes, key: &[u8], snapshot: u64) -> MidgeResult<(KeyState, u64)> {
    let mut state = KeyState::Absent;
    let (decoded, _) = merge_point_run(page, key, snapshot, &mut state, None)?;
    Ok((state, decoded))
}

fn walk(page: &Bytes, reverse: bool) -> MidgeResult<usize> {
    let mut cursor =
        BlockEntryCursor::new(page.clone(), reverse, None, ScanIntervalScratch::default())?;
    let mut rows = 0;
    while cursor.next()?.is_some() {
        rows += 1;
    }
    Ok(rows)
}

fn with_word(page: &Bytes, at: usize, word: u32) -> Bytes {
    let mut bytes = page.to_vec();
    bytes[at..at + 4].copy_from_slice(&word.to_le_bytes());
    Bytes::from(bytes)
}

fn with_restart_word(page: &Bytes, restart: usize, word: u32) -> Bytes {
    let layout = DataBlockLayout::read(page).expect("valid fixture page");
    with_word(page, layout.data_end + restart * 4, word)
}

#[test]
fn should_preserve_exact_page_bytes_when_crossing_a_full_block_boundary() {
    // Arrange
    let large_value = [b'x'; 3843];
    let mut rows = (3..=18_u64)
        .rev()
        .map(|sequence| row(b"prefix-a", sequence, Some(b"")))
        .collect::<Vec<_>>();
    rows.push(PendingEntry {
        expiration: Some(7),
        ..row(b"prefix-a", 2, None)
    });
    rows.push(row(b"prefix-a", 1, Some(&large_value)));
    rows.push(PendingEntry {
        op_type: EntryType::Insert,
        ..row(b"prefix-b", 1, Some(b"v"))
    });

    // Act
    let pages = pages(4096, rows);

    // Assert: first key, fifteen shared keys, a continued restart, then the full page.
    let mut expected_first = b"\0\x08\0\x12\0\0\0\0\0\0\0\0prefix-a".to_vec();
    for sequence in (3..=17_u64).rev() {
        expected_first.extend_from_slice(b"\x08\0\0");
        expected_first.extend_from_slice(&sequence.to_le_bytes());
        expected_first.push(0);
    }
    expected_first.extend_from_slice(b"\0\x08\0\x02\0\0\0\0\0\0\0\x82\x07\0\0\0\0\0\0\0prefix-a");
    expected_first.extend_from_slice(b"\x08\0\x83\x1e\x01\0\0\0\0\0\0\0\0");
    expected_first.extend_from_slice(&large_value);
    expected_first.extend_from_slice(b"\0\0\0\0\xc8\0\0\x80\x02\0\0\0");
    let expected_second = b"\0\x08\x01\x01\0\0\0\0\0\0\0\x01prefix-bv\0\0\0\0\x01\0\0\0";
    assert_eq!(expected_first.len(), 4096);
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0], expected_first);
    assert_eq!(pages[1].as_ref(), expected_second);
}

#[test]
fn should_bound_point_decoding_to_one_restart_interval_after_binary_search() -> MidgeResult<()> {
    // Arrange
    let page = one_page(put_rows(&unique_keys(512)));

    for index in [0_u64, 15, 16, 17, 255, 500, 511] {
        // Act
        let key = format!("restart/{index:04}");
        let (state, decoded) = point(&page, key.as_bytes(), u64::MAX)?;

        // Assert: the correct version is found within the bounded decode work.
        assert!(matches!(state, KeyState::Value(_, sequence, None, _) if sequence == index + 1));
        assert!(decoded <= 16 + 7, "index={index} decoded={decoded}");
    }
    Ok(())
}

#[test]
fn should_reject_an_entry_that_crosses_a_restart_offset() -> MidgeResult<()> {
    // Arrange
    let page = one_page(put_rows(&unique_keys(512)));
    let (offset, continued) = DataBlockLayout::read(&page)?.restart(1)?;
    assert!(!continued);
    let page = with_restart_word(&page, 1, u32::try_from(offset - 1).expect("offset"));
    let mut decoder = BlockEntryDecoder::default();

    // Act
    for sequence in 1..16 {
        let entry = decoder
            .next(&page, None, "test decoder key")?
            .expect("entry before the malformed restart");
        assert_eq!(entry.sequence, sequence);
    }
    let result = decoder.next(&page, None, "test decoder key");

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_preserve_snapshot_visibility_across_restart_intervals_in_both_directions(
) -> MidgeResult<()> {
    // Arrange: the target begins mid-interval and spans eight restarts.
    let mut rows = (0..8)
        .map(|index| row(format!("a/{index}").as_bytes(), 1, Some(b"before")))
        .collect::<Vec<_>>();
    rows.extend((73..=200_u64).rev().map(|sequence| {
        row(
            b"b/target",
            sequence,
            (sequence != 90).then_some(b"version".as_slice()),
        )
    }));
    rows.push(row(b"c/after", 1, Some(b"after")));
    let page = one_page(rows);

    // Act: a restart on the same user key must not skip its head.
    let (visible, decoded) = point(&page, b"b/target", 80)?;

    // Assert
    assert!(matches!(visible, KeyState::Value(_, 80, None, _)));
    assert!(decoded <= 128 + 16 + 6);
    assert_eq!(point(&page, b"b/target", 90)?.0, KeyState::Tombstone(90));
    for reverse in [false, true] {
        let mut versions = Vec::new();
        visit_point_page(
            &page,
            reverse,
            ResourceBudget::new(1 << 20).into(),
            |key, state| {
                if key.as_ref() == b"b/target" {
                    versions.push(state);
                }
                Ok(true)
            },
        )?;
        assert_eq!(versions.len(), 128, "reverse={reverse}");
    }
    Ok(())
}

#[test]
fn should_reject_point_lookup_when_repeated_key_restart_loses_its_continuation_bit(
) -> MidgeResult<()> {
    // Arrange: one user key spans eight independent restart intervals.
    let page = one_page(
        (1..=128_u64)
            .rev()
            .map(|sequence| row(b"same-key", sequence, Some(b"version"))),
    );
    let layout = DataBlockLayout::read(&page)?;
    assert!(layout.restart_count > 1);
    let at = layout.data_end + 4;
    let restart = u32::from_le_bytes(page[at..at + 4].try_into().expect("word"));
    assert_ne!(restart & CONTINUED_KEY, 0);
    assert!(matches!(
        point(&page, b"same-key", 1)?.0,
        KeyState::Value(_, 1, None, _)
    ));

    // Act: an old snapshot seeks through the production point decoder.
    let result = point(
        &with_word(&page, at, restart & !CONTINUED_KEY),
        b"same-key",
        1,
    );

    // Assert: invalid restart metadata must fail closed instead of hiding the
    // version that begins after the corrupted boundary.
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "a false continuation bit must not turn a visible old value into an absent key: {result:?}"
    );
    Ok(())
}

#[test]
fn should_reject_invalid_restart_directories_before_entry_decoding() -> MidgeResult<()> {
    // Arrange
    let page = one_page(put_rows(&unique_keys(512)));
    let data_end = DataBlockLayout::parse(&page)?.data_end;
    let count_at = page.len() - 4;
    let malformed = [0, u32::MAX]
        .map(|count| with_word(&page, count_at, count))
        .into_iter()
        .chain(
            [0, 1, u32::try_from(data_end).expect("offset")]
                .map(|offset| with_word(&page, data_end + 4, offset)),
        );

    for page in malformed {
        // Act: full decoding visits and validates every boundary.
        let result = visit_point_page(&page, false, ResourceBudget::new(1 << 20).into(), |_, _| {
            Ok(true)
        });

        // Assert: a malformed directory cannot produce a complete walk.
        assert!(result.is_err());
    }
    Ok(())
}

#[test]
fn should_fail_scan_cursor_in_both_directions_when_restart_directory_is_corrupt() -> MidgeResult<()>
{
    // Arrange: one page of 512 unique keys, 32 restart intervals.
    let page = one_page(put_rows(&unique_keys(512)));
    let layout = DataBlockLayout::read(&page)?;
    let offset = |restart: usize| {
        u32::try_from(layout.restart(restart).expect("restart").0).expect("offset")
    };
    let corrupt = [
        (
            "entry crosses the restart",
            with_restart_word(&page, 1, offset(1) - 1),
        ),
        (
            "restart inside an entry",
            with_restart_word(&page, 1, offset(1) + 1),
        ),
        (
            "restart repeats its predecessor",
            with_restart_word(&page, 2, offset(1)),
        ),
        (
            "restart runs backwards",
            with_restart_word(&page, 2, offset(1) - 1),
        ),
        (
            "restart past the data",
            with_restart_word(&page, 31, u32::try_from(layout.data_end).expect("offset")),
        ),
    ];
    assert_eq!(walk(&page, false)?, 512);
    assert_eq!(walk(&page, true)?, 512);

    for (case, page) in corrupt {
        for reverse in [false, true] {
            // Act
            let result = walk(&page, reverse);

            // Assert
            assert!(
                matches!(result, Err(MidgeError::Corruption(_))),
                "{case}, reverse={reverse}: {result:?}"
            );
        }
    }
    Ok(())
}

fn walk_carried(
    page: &Bytes,
    budget: &ResourceBudget,
    scratch: ScanIntervalScratch,
) -> (usize, MidgeResult<()>, ScanIntervalScratch) {
    let mut cursor =
        match BlockEntryCursor::new(page.clone(), false, Some(budget.clone().into()), scratch) {
            Ok(cursor) => cursor,
            Err(error) => return (0, Err(error), ScanIntervalScratch::default()),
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
    // Arrange: two pages; the second has a repeated restart.
    let pages = pages(4096, put_rows(&mixed_length_keys(600)));
    let (first, second) = (&pages[0], &pages[1]);
    let layout = DataBlockLayout::read(second)?;
    assert!(layout.restart_count >= 3);
    let repeated = u32::try_from(layout.restart(1)?.0).expect("offset");
    let corrupt = with_restart_word(second, 2, repeated);
    let budget = ResourceBudget::new(16 * 1024 * 1024);

    // Act
    let (first_rows, first_result, scratch) =
        walk_carried(first, &budget, ScanIntervalScratch::default());
    let (good_rows, good_result, _) = walk_carried(second, &budget, ScanIntervalScratch::default());
    let (corrupt_rows, corrupt_result, scratch) = walk_carried(&corrupt, &budget, scratch);
    drop(scratch);

    // Assert: the carried scratch decodes the valid prefix, then fails closed.
    first_result?;
    good_result?;
    assert!(first_rows > 0);
    // Restarts 1 and 2 share an offset: interval 1 is empty, so only
    // interval 0 decodes.
    assert_eq!(corrupt_rows, RESTART_INTERVAL);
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
    let keys = mixed_length_keys(4000);
    let longest = keys.iter().map(Vec::len).max().expect("keys");
    let pages = pages(4096, put_rows(&keys));
    assert!(pages.len() >= 8, "pages={}", pages.len());
    let budget = ResourceBudget::new(16 * 1024 * 1024);
    let mut scratch = ScanIntervalScratch::default();
    let mut carried = Vec::new();

    // Act: only the scratch outlives each page's walk.
    for page in &pages {
        let (rows, result, next) = walk_carried(page, &budget, scratch);
        result?;
        assert!(rows > 0);
        scratch = next;
        carried.push(budget.used());
    }

    // Assert: the carried charge does not grow with the pages walked.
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
    page: &Bytes,
    scratch: ScanIntervalScratch,
) -> MidgeResult<(Vec<Vec<u8>>, ScanIntervalScratch)> {
    let mut cursor = BlockEntryCursor::new(page.clone(), true, None, scratch)?;
    let mut keys = Vec::new();
    while let Some(entry) = cursor.next()? {
        keys.push(entry.key.to_vec());
    }
    Ok((keys, cursor.into_scratch()))
}

#[test]
fn should_reverse_scan_exact_rows_when_scratch_moves_to_a_block_with_two_restarts(
) -> MidgeResult<()> {
    // Arrange: page A (short keys) ends its reverse walk on interval 0,
    // leaving its restart 1 offset cached; page B (long keys) has two
    // restarts, and its restart 1 lies past A's, so a stale cached offset
    // would fall inside a valid entry of B.
    let long = (0..20)
        .map(|index| {
            let mut key = format!("b/{index:04}").into_bytes();
            key.resize(60, b'x');
            key
        })
        .collect::<Vec<_>>();
    let short = (0..64)
        .map(|index| format!("a/{index:02}").into_bytes())
        .collect::<Vec<_>>();
    let page_a = one_page(put_rows(&short));
    let page_b = one_page(put_rows(&long));
    let layout_a = DataBlockLayout::read(&page_a)?;
    let layout_b = DataBlockLayout::read(&page_b)?;
    assert_eq!(layout_b.restart_count, 2);
    assert!(layout_a.restart(1)?.0 < layout_b.restart(1)?.0);

    // Act
    let (_, scratch) = reverse_keys(&page_a, ScanIntervalScratch::default())?;
    let (keys, _) = reverse_keys(&page_b, scratch)?;

    // Assert
    let mut expected = long;
    expected.reverse();
    assert_eq!(keys, expected);
    Ok(())
}

#[test]
fn should_hold_one_key_arena_when_decoding_an_interval_of_long_keys() -> MidgeResult<()> {
    // Arrange
    const KEY_LEN: usize = 100;
    let keys = (0..32)
        .map(|index| {
            let mut key = format!("{index:04}").into_bytes();
            key.resize(KEY_LEN, b'k');
            key
        })
        .collect::<Vec<_>>();
    let page = one_page(put_rows(&keys));
    let budget = ResourceBudget::new(1024 * 1024);

    // Act
    let decoded = {
        let mut scratch = ScanIntervalScratch::default();
        scratch.attach(&page)?;
        scan::decode_scan_interval(&page, 0, false, Some(&budget.clone().into()), &mut scratch)?
    };

    // Assert: beyond what the decoded interval retains, the peak held only
    // the decoder's own copy of the current key.
    assert_eq!(decoded.len(), RESTART_INTERVAL);
    let transient = budget.peak() - budget.used();
    assert!(
        transient <= KEY_LEN,
        "decoding held {transient} transient bytes beyond the retained interval"
    );
    Ok(())
}
