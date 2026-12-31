use super::super::*;
use super::*;
use crate::runtime::read_snapshot::table_fixture::{memory_snapshot, Database, Row};

/// One live row without an expiration.
fn put<'a>(key: &'a [u8], value: &'a [u8], sequence: u64) -> Row<'a> {
    (key, Some(value), sequence, None)
}

#[test]
fn should_detect_range_conflict_from_newer_range_tombstone_in_sst() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    database.publish(0, &[put(b"m", b"old", 5)], &[(b"a", b"z", 15)]);
    let snapshot = database.snapshot();

    // Act
    let newer = snapshot.any_sequence_after_in_range(b"b", b"y", 10)?;
    let none = snapshot.any_sequence_after_in_range(b"b", b"y", 15)?;

    // Assert
    assert_eq!(newer, Some(15));
    assert_eq!(none, None);
    Ok(())
}

#[test]
fn should_reject_conflicting_equal_sequence_ssts_across_reads() {
    // Arrange
    let mut database = Database::new();
    database.publish(
        0,
        &[put(b"key", b"value", 5), put(b"neighbor", b"value", 4)],
        &[],
    );
    database.publish(0, &[(b"key", None, 5, None)], &[]);
    let snapshot = database.snapshot();

    // Act
    let point = snapshot.get(b"key", u64::MAX);
    let batch = snapshot.batch_get_bytes(&[b"key", b"neighbor"], u64::MAX, &mut [None, None]);
    let range = snapshot.range_scan(b"", b"", u64::MAX);
    let first = snapshot.state_scan(None, None, false, u64::MAX).next();

    // Assert
    assert!(matches!(point, Err(MidgeError::Corruption(_))));
    assert!(matches!(batch, Err(MidgeError::Corruption(_))));
    assert!(matches!(range, Err(MidgeError::Corruption(_))));
    assert!(matches!(first, Some(Err(MidgeError::Corruption(_)))));
}

#[test]
fn should_accept_identical_deletes_when_replayed_into_two_ssts() -> MidgeResult<()> {
    // Arrange: recovery can legitimately replay a delete at its sequence.
    let mut database = Database::new();
    database.publish(0, &[(b"key", None, 5, None)], &[]);
    database.publish(0, &[(b"key", None, 5, None)], &[]);
    let snapshot = database.snapshot();

    // Act
    let point = snapshot.get(b"key", u64::MAX)?;
    let range = snapshot.range_scan(b"", b"", u64::MAX)?;
    let first = snapshot.state_scan(None, None, false, u64::MAX).next();

    // Assert
    assert_eq!(point, None);
    assert_eq!(range, [] as [(Vec<u8>, Vec<u8>); 0]);
    assert!(first.is_none());
    Ok(())
}

#[test]
fn should_reject_equal_sequence_ssts_when_only_their_expiration_differs() {
    // Arrange: TTL interpretation must not hide differing persisted metadata.
    let mut database = Database::new();
    database.publish(0, &[(b"key", Some(b"value"), 5, Some(1))], &[]);
    database.publish(0, &[(b"key", Some(b"value"), 5, Some(2))], &[]);
    let snapshot = database.snapshot();

    // Act
    let point = snapshot.get(b"key", u64::MAX);
    let first = snapshot.state_scan(None, None, false, u64::MAX).next();

    // Assert
    assert!(matches!(point, Err(MidgeError::Corruption(_))));
    assert!(matches!(first, Some(Err(MidgeError::Corruption(_)))));
}

#[test]
fn should_accept_identical_expired_value_replayed_in_memtable() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    database.publish(0, &[(b"key", Some(b"value"), 5, Some(1))], &[]);
    database.state.column_families[&0]
        .memtable
        .put_bytes_with_seq(
            bytes::Bytes::from_static(b"key"),
            bytes::Bytes::from_static(b"value"),
            5,
            Some(1),
        )?;
    let snapshot = Arc::new(
        Arc::into_inner(database.snapshot())
            .expect("unshared snapshot")
            .with_read_time_millis(2),
    );

    // Act
    let result = snapshot.get(b"key", u64::MAX);

    // Assert
    assert_eq!(result?, None);
    assert_eq!(snapshot.range_scan(b"", b"", u64::MAX)?.len(), 0);
    assert!(snapshot
        .state_scan(None, None, false, u64::MAX)
        .next()
        .is_none());
    Ok(())
}

#[test]
fn should_share_indexed_sst_view_across_consecutive_snapshots() {
    // Arrange
    let database = Database::new();

    // Act
    let first = database.snapshot();
    let second = database.snapshot();

    // Assert
    assert!(first.shares_sst_view_with(&second));
}

#[test]
fn should_consult_only_adjacent_lower_level_files_for_point_lookup() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    for index in 0..128_u64 {
        let key = index.to_be_bytes();
        database.publish(1, &[put(&key, &key, index + 1)], &[]);
    }
    let snapshot = database.snapshot();
    let key = 64_u64.to_be_bytes();

    // Act
    let value = snapshot.get(&key, u64::MAX)?;

    // Assert
    assert_eq!(value.as_deref(), Some(key.as_slice()));
    let checked = snapshot.diagnostics.snapshot().candidate_sst_files_checked;
    assert!(checked <= 2, "checked {checked} of 128 level files");
    Ok(())
}

#[test]
fn should_use_one_sequential_cursor_per_complete_lower_level_in_both_directions() -> MidgeResult<()>
{
    // Arrange
    let mut database = Database::new();
    for index in 0..64_u64 {
        let key = format!("key-{index:04}").into_bytes();
        database.publish(1, &[put(&key, &key, index + 1)], &[]);
    }
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        // Act
        let mut scan = snapshot.state_scan(None, None, reverse, u64::MAX);
        scan.initialize()?;
        let cursor_slots = scan
            .sources
            .iter()
            .filter(|source| {
                matches!(
                    &source.iterator,
                    SnapshotStateIterator::Sst(_) | SnapshotStateIterator::SstLevel(_)
                )
            })
            .count();
        let rows = scan.collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        assert_eq!(cursor_slots, 1);
        assert_eq!(rows.len(), 64);
        let (first, last) = if reverse {
            (b"key-0063".as_slice(), b"key-0000".as_slice())
        } else {
            (b"key-0000".as_slice(), b"key-0063".as_slice())
        };
        assert_eq!(rows.first().map(|row| row.0.as_ref()), Some(first));
        assert_eq!(rows.last().map(|row| row.0.as_ref()), Some(last));
    }
    Ok(())
}

#[test]
fn should_merge_equal_boundary_key_once_in_each_scan_direction() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    database.publish(0, &[put(b"a", b"first-a", 1), put(b"b", b"old-b", 2)], &[]);
    database.publish(0, &[put(b"b", b"new-b", 3), put(b"c", b"second-c", 4)], &[]);
    let snapshot = database.snapshot();

    // Act
    let point = snapshot.get(b"b", u64::MAX)?;
    let forward = snapshot
        .state_scan(None, None, false, u64::MAX)
        .collect::<MidgeResult<Vec<_>>>()?;
    let reverse = snapshot
        .state_scan(None, None, true, u64::MAX)
        .collect::<MidgeResult<Vec<_>>>()?;

    // Assert
    assert_eq!(point.as_deref(), Some(b"new-b".as_slice()));
    assert_eq!(forward.len(), 3);
    assert_eq!(reverse.len(), 3);
    assert_eq!(forward[1].0.as_ref(), b"b");
    assert_eq!(forward[1].1.as_ref(), b"new-b");
    assert_eq!(reverse[1].0.as_ref(), b"b");
    assert_eq!(reverse[1].1.as_ref(), b"new-b");
    Ok(())
}

/// Builds a memory-mode snapshot with `keys` point writes at sequence 1
/// and `ranges` (start, end, seq) range tombstones.
fn snapshot_with_ranges(
    keys: &[(Vec<u8>, u64)],
    ranges: &[(Vec<u8>, Vec<u8>, u64)],
) -> Arc<ReadSnapshot> {
    let memtable = SkipListMemtable::new();
    for (key, seq) in keys {
        memtable
            .put_with_seq(key.clone(), b"v".to_vec(), *seq, None)
            .expect("put");
    }
    for (start, end, seq) in ranges {
        memtable
            .delete_range_with_seq(start, end, *seq)
            .expect("delete range");
    }
    memory_snapshot(Arc::new(memtable), Vec::new())
}

#[test]
fn should_bound_tombstone_work_by_keys_plus_tombstones_when_none_cover_returned_keys() {
    // Arrange: 2,000 live keys under "k", 2,000 old noncovering ranges
    // under "z" that overlap the unbounded scan but cover no key.
    let keys: Vec<(Vec<u8>, u64)> = (0..2_000u32)
        .map(|i| (format!("k{i:06}").into_bytes(), 100))
        .collect();
    let ranges: Vec<(Vec<u8>, Vec<u8>, u64)> = (0..2_000u32)
        .map(|i| {
            (
                format!("z{i:06}").into_bytes(),
                format!("z{i:06}~").into_bytes(),
                1,
            )
        })
        .collect();
    let snapshot = snapshot_with_ranges(&keys, &ranges);

    // Act
    let mut scan = snapshot.state_scan(None, None, false, u64::MAX);
    let rows = scan
        .by_ref()
        .collect::<MidgeResult<Vec<_>>>()
        .expect("scan");

    // Assert: work is linear in K + T, not K x T.
    assert_eq!(rows.len(), 2_000);
    let bound = 8 * (keys.len() + ranges.len()) as u64;
    assert!(
        scan.tombstone_work() <= bound,
        "tombstone work {} exceeds {bound}",
        scan.tombstone_work()
    );
}

#[test]
fn should_match_brute_force_oracle_when_scans_cross_overlapping_range_tombstones() {
    let key = |n: u64| format!("k{n:02}").into_bytes();
    let mut state = 0x9e37_79b9_u64;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    for round in 0..40 {
        // Arrange: versions and tombstones share a small sequence space so
        // equal-sequence ties, nesting and overlap all occur, split
        // between the active and an immutable memtable.
        let active = SkipListMemtable::new();
        let immutable = SkipListMemtable::new();
        let mut versions: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut ranges: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
        for n in 0..30 {
            for seq in 1..=8 {
                if next(4) == 0 {
                    let table = if next(2) == 0 { &active } else { &immutable };
                    table
                        .put_with_seq(key(n), format!("v{n}-{seq}").into_bytes(), seq, None)
                        .expect("put");
                    versions.push((key(n), seq));
                }
            }
        }
        for _ in 0..10 {
            let (a, b) = (next(31), next(31));
            let (start, end, seq) = (key(a.min(b)), key(a.max(b) + 1), 1 + next(8));
            let table = if next(2) == 0 { &active } else { &immutable };
            table
                .delete_range_with_seq(&start, &end, seq)
                .expect("range");
            ranges.push((start, end, seq));
        }
        let snapshot = memory_snapshot(Arc::new(active), vec![Arc::new(immutable)]);

        for sequence in [3, 5, u64::MAX] {
            for (start, end) in [
                (None, None),
                (Some(key(5)), Some(key(22))),
                (Some(key(9)), None),
                (None, Some(key(14))),
            ] {
                // Oracle: newest version visible at `sequence`, hidden by
                // any visible range with an equal or higher sequence.
                let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                for n in 0..30 {
                    let k = key(n);
                    if start.as_ref().is_some_and(|s| &k < s)
                        || end.as_ref().is_some_and(|e| &k >= e)
                    {
                        continue;
                    }
                    let newest = versions
                        .iter()
                        .filter(|(vk, vs)| *vk == k && *vs <= sequence)
                        .map(|(_, vs)| *vs)
                        .max();
                    let Some(newest) = newest else { continue };
                    let hidden = ranges.iter().any(|(rs, re, rq)| {
                        *rq <= sequence && *rq >= newest && *rs <= k && k < *re
                    });
                    if !hidden {
                        expected.push((k, format!("v{n}-{newest}").into_bytes()));
                    }
                }

                for reverse in [false, true] {
                    for limit in [None, Some(3_usize)] {
                        // Act
                        let scan =
                            snapshot.state_scan(start.clone(), end.clone(), reverse, sequence);
                        let rows: Vec<(Vec<u8>, Vec<u8>)> = scan
                            .take(limit.unwrap_or(usize::MAX))
                            .map(|row| {
                                let (k, v) = row.expect("row");
                                (k.to_vec(), v.to_vec())
                            })
                            .collect();

                        // Assert
                        let mut want = expected.clone();
                        if reverse {
                            want.reverse();
                        }
                        want.truncate(limit.unwrap_or(usize::MAX));
                        assert_eq!(
                                rows, want,
                                "round {round} seq {sequence} bounds {start:?}..{end:?} reverse {reverse} limit {limit:?}"
                            );
                    }
                }
            }
        }
    }
}

fn hundred_thousand_key_snapshot() -> (Arc<SkipListMemtable>, Arc<ReadSnapshot>) {
    let memtable = Arc::new(SkipListMemtable::new());
    for i in 0..100_000_u64 {
        memtable
            .put_with_seq(
                format!("key:{i:06}").into_bytes(),
                b"v".to_vec(),
                i + 1,
                None,
            )
            .expect("put");
    }
    let snapshot = memory_snapshot(Arc::clone(&memtable), Vec::new());
    (memtable, snapshot)
}

#[test]
fn should_visit_only_requested_rows_when_scanning_a_single_memtable() {
    // Arrange
    let (memtable, snapshot) = hundred_thousand_key_snapshot();

    // Act
    let mut rows = snapshot
        .single_memtable_rows(Some(b"key:050000"), None, false, u64::MAX)
        .expect("only the active memtable");
    let before = memtable.scan_nodes_visited();
    let page: Vec<_> = rows.by_ref().take(256).collect();
    let after = memtable.scan_nodes_visited();

    // Assert
    assert_eq!(before, 0);
    assert_eq!(after, 256);
    assert_eq!(page.len(), 256);
    assert_eq!(page[0].0.as_ref(), b"key:050000");
    assert_eq!(page[255].0.as_ref(), b"key:050255");
    assert_eq!(rows.next().unwrap().0.as_ref(), b"key:050256");
}

#[test]
fn should_visit_only_live_rows_up_to_the_limit_when_counting_a_clean_memtable() {
    // Arrange
    let (memtable, snapshot) = hundred_thousand_key_snapshot();
    let rows = snapshot
        .single_memtable_rows(Some(b"key:050000"), None, false, u64::MAX)
        .expect("only the active memtable");

    // Act
    let count = rows.count_visible(Some(12_000));

    // Assert
    assert_eq!(count, 12_000);
    assert_eq!(memtable.scan_nodes_visited(), 12_000);
}

#[test]
fn should_touch_few_nodes_given_hundred_thousand_keys_when_forward_scan_takes_ten() {
    // Arrange (#920)
    let (memtable, snapshot) = hundred_thousand_key_snapshot();

    // Act
    let rows: Vec<_> = snapshot
        .state_scan(None, None, false, u64::MAX)
        .take(10)
        .collect::<MidgeResult<_>>()
        .expect("scan rows");

    // Assert: the scan's cost follows the rows taken, not the range.
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0].0.as_ref(), b"key:000000");
    assert!(
        memtable.scan_nodes_visited() <= 300,
        "visited {} nodes",
        memtable.scan_nodes_visited()
    );
}

#[test]
fn should_touch_few_nodes_given_hundred_thousand_keys_when_reverse_scan_takes_ten() {
    // Arrange (#920)
    let (memtable, snapshot) = hundred_thousand_key_snapshot();

    // Act
    let rows: Vec<_> = snapshot
        .state_scan(None, None, true, u64::MAX)
        .take(10)
        .collect::<MidgeResult<_>>()
        .expect("scan rows");

    // Assert
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0].0.as_ref(), b"key:099999");
    assert!(
        memtable.scan_nodes_visited() <= 300,
        "visited {} nodes",
        memtable.scan_nodes_visited()
    );
}
