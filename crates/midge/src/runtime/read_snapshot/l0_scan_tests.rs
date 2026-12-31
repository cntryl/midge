use super::super::*;
use super::*;
use crate::runtime::read_snapshot::table_fixture::{snapshot_of, Database};

type Point<'a> = (&'a [u8], &'a [u8], u64);
type Tombstone<'a> = (&'a [u8], &'a [u8], u64);

fn table(database: &mut Database, level: u32, points: &[Point<'_>], tombstones: &[Tombstone<'_>]) {
    let rows = points
        .iter()
        .map(|(key, value, sequence)| (*key, Some(*value), *sequence, None))
        .collect::<Vec<_>>();
    database.publish(level, &rows, tombstones);
}

fn pairs(expected: &[(&[u8], &[u8])]) -> Vec<(bytes::Bytes, bytes::Bytes)> {
    expected
        .iter()
        .map(|(key, value)| {
            (
                bytes::Bytes::copy_from_slice(key),
                bytes::Bytes::copy_from_slice(value),
            )
        })
        .collect()
}

#[test]
fn should_scan_disjoint_l0_inventory_with_one_source_when_files_are_many() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    let mut expected = Vec::new();
    for index in 0..128_u64 {
        let key = format!("key-{index:03}").into_bytes();
        table(&mut database, 0, &[(&key, &key, index + 1)], &[]);
        expected.push((bytes::Bytes::from(key.clone()), bytes::Bytes::from(key)));
    }
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        // Act
        let mut scan = snapshot.state_scan(None, None, reverse, u64::MAX);
        scan.initialize()?;
        let sources = scan
            .sources
            .iter()
            .filter(|source| !matches!(source.iterator, SnapshotStateIterator::Memory(_)))
            .count();
        let rows = scan.collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        let mut ordered = expected.clone();
        if reverse {
            ordered.reverse();
        }
        assert_eq!(rows, ordered);
        assert_eq!(sources, 1);
    }
    Ok(())
}

#[test]
fn should_preserve_scan_visibility_when_l0_files_overlap() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    table(
        &mut database,
        0,
        &[(b"a", b"old", 1), (b"b", b"old", 1), (b"c", b"old", 1)],
        &[],
    );
    table(
        &mut database,
        0,
        &[(b"c", b"next", 2), (b"d", b"next", 2), (b"e", b"next", 2)],
        &[],
    );
    table(
        &mut database,
        0,
        &[(b"b", b"overlap", 3), (b"d", b"overlap", 3)],
        &[(b"c", b"d", 4)],
    );
    table(&mut database, 0, &[(b"a", b"later", 5)], &[(b"d", b"e", 5)]);
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        for (sequence, expected) in [
            (
                2,
                pairs(&[
                    (b"a", b"old"),
                    (b"b", b"old"),
                    (b"c", b"next"),
                    (b"d", b"next"),
                    (b"e", b"next"),
                ]),
            ),
            (
                u64::MAX,
                pairs(&[(b"a", b"later"), (b"b", b"overlap"), (b"e", b"next")]),
            ),
        ] {
            // Act
            let rows = snapshot
                .state_scan(None, None, reverse, sequence)
                .collect::<MidgeResult<Vec<_>>>()?;

            // Assert
            let mut expected = expected;
            if reverse {
                expected.reverse();
            }
            assert_eq!(rows, expected);
        }
    }
    Ok(())
}

#[test]
fn should_accept_identical_l0_values_when_sources_share_a_sequence() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    table(&mut database, 0, &[(b"a", b"unrelated", 7)], &[]);
    table(
        &mut database,
        0,
        &[(b"m", b"newest", 7), (b"z", b"newest-end", 7)],
        &[],
    );
    table(&mut database, 0, &[(b"m", b"newest", 7)], &[]);
    table(&mut database, 0, &[(b"z", b"newest-end", 7)], &[]);
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        // Act
        let rows = snapshot
            .state_scan(None, None, reverse, u64::MAX)
            .collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        let value = |wanted: &[u8]| {
            rows.iter()
                .find(|(key, _)| key.as_ref() == wanted)
                .map(|(_, value)| value.as_ref())
        };
        assert_eq!(value(b"m"), Some(b"newest".as_slice()));
        assert_eq!(value(b"z"), Some(b"newest-end".as_slice()));
    }
    Ok(())
}

#[test]
fn should_apply_tombstone_only_l0_files_when_disjoint_runs_are_chained() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    table(
        &mut database,
        0,
        &[(b"l", b"old", 1), (b"z", b"old", 1)],
        &[],
    );
    table(&mut database, 0, &[(b"z", b"new", 3)], &[]);
    table(&mut database, 0, &[], &[(b"k", b"m", 5)]);
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        // Act
        let latest = snapshot
            .state_scan(None, None, reverse, u64::MAX)
            .collect::<MidgeResult<Vec<_>>>()?;
        let historical = snapshot
            .state_scan(None, None, reverse, 2)
            .collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        assert_eq!(latest, pairs(&[(b"z", b"new")]));
        assert_eq!(historical.len(), 2);
        assert!(historical.iter().all(|(_, value)| value.as_ref() == b"old"));
    }
    Ok(())
}

#[test]
fn should_keep_newest_endpoint_value_when_l0_bounds_touch() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    table(
        &mut database,
        0,
        &[(b"m", b"oldest", 6), (b"z", b"right", 7)],
        &[],
    );
    table(
        &mut database,
        0,
        &[(b"a", b"left", 7), (b"m", b"newest", 7)],
        &[],
    );
    let snapshot = database.snapshot();

    for reverse in [false, true] {
        // Act
        let rows = snapshot
            .state_scan(None, None, reverse, u64::MAX)
            .collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].0.as_ref(), b"m");
        assert_eq!(rows[1].1.as_ref(), b"newest");
    }
    Ok(())
}

#[test]
fn should_consult_only_intersecting_l0_files_when_scan_bounds_are_narrow() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    for index in 0..128_u64 {
        let key = format!("key-{index:03}").into_bytes();
        table(&mut database, 0, &[(&key, &key, index + 1)], &[]);
    }

    for reverse in [false, true] {
        let snapshot = database.snapshot();
        let before = snapshot.diagnostics.snapshot().candidate_sst_files_checked;

        // Act
        let rows = snapshot
            .state_scan(
                Some(b"key-064".to_vec()),
                Some(b"key-065".to_vec()),
                reverse,
                u64::MAX,
            )
            .collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        assert_eq!(rows, pairs(&[(b"key-064", b"key-064")]));
        let checked = snapshot.diagnostics.snapshot().candidate_sst_files_checked - before;
        assert_eq!(checked, 1);
    }
    Ok(())
}

#[test]
fn should_consult_only_files_reached_by_cursor_when_scan_is_limited() -> MidgeResult<()> {
    // Arrange: 200 L1 files, one key each (#390).
    let mut database = Database::new();
    for index in 0..200_u64 {
        let key = format!("key-{index:03}").into_bytes();
        table(&mut database, 1, &[(&key, &key, index + 1)], &[]);
    }

    for reverse in [false, true] {
        let snapshot = database.snapshot();
        let before = snapshot.diagnostics.snapshot().candidate_sst_files_checked;

        // Act
        let first = snapshot
            .state_scan(None, None, reverse, u64::MAX)
            .next()
            .transpose()?;

        // Assert: the first row needs the first file, and at most the
        // next one to establish the level cursor's following head.
        assert!(first.is_some());
        let checked = snapshot.diagnostics.snapshot().candidate_sst_files_checked - before;
        assert!(checked <= 2, "checked {checked} SSTs to return one row");
    }
    Ok(())
}

/// L1 holds `a`, a range tombstone over `[k, p)` at sequence 10, and `z`,
/// spread over three disjoint files. `m` (sequence 1) lives in L2. The
/// middle L1 file's point keys are placed by `middle`.
fn l1_tombstone_over_l2_key(middle: &[Point<'_>]) -> Database {
    let mut database = Database::new();
    table(&mut database, 2, &[(b"m", b"m", 1)], &[]);
    table(&mut database, 1, &[(b"a", b"a", 5)], &[]);
    table(&mut database, 1, middle, &[(b"k", b"p", 10)]);
    table(&mut database, 1, &[(b"z", b"z", 6)], &[]);
    database
}

#[test]
fn should_hide_lower_level_key_when_upper_level_file_holds_covering_tombstone() -> MidgeResult<()> {
    // The covering file holds only the tombstone, point keys after the
    // covered key, or point keys before it.
    let middles: [&[Point<'_>]; 3] = [&[], &[(b"o", b"o", 11)], &[(b"k", b"k", 11)]];
    for middle in middles {
        // Arrange
        let database = l1_tombstone_over_l2_key(middle);
        let mut expected: Vec<&[u8]> = vec![b"a"];
        expected.extend(middle.iter().map(|(key, _, _)| *key));
        expected.push(b"z");

        for reverse in [false, true] {
            // Act
            let keys = database
                .snapshot()
                .state_scan(None, None, reverse, u64::MAX)
                .map(|row| row.map(|(key, _)| key))
                .collect::<MidgeResult<Vec<_>>>()?;

            // Assert
            let mut want: Vec<bytes::Bytes> = expected
                .iter()
                .map(|key| bytes::Bytes::copy_from_slice(key))
                .collect();
            if reverse {
                want.reverse();
            }
            assert_eq!(keys, want, "middle={middle:?} reverse={reverse}");
        }
    }
    Ok(())
}

#[test]
fn should_hide_memtable_key_when_level_file_holds_covering_tombstone() -> MidgeResult<()> {
    // Arrange: `m` sits in the memtable at a sequence below the L1
    // tombstone, so only the level file's tombstone can hide it.
    let mut database = Database::new();
    table(&mut database, 1, &[(b"a", b"a", 5)], &[]);
    table(&mut database, 1, &[], &[(b"k", b"p", 10)]);
    table(&mut database, 1, &[(b"z", b"z", 6)], &[]);
    database.state.column_families[&0].memtable.put_with_seq(
        b"m".to_vec(),
        b"m".to_vec(),
        1,
        None,
    )?;
    let snapshot = snapshot_of(&database.state, 0);

    for reverse in [false, true] {
        // Act
        let keys = snapshot
            .state_scan(None, None, reverse, u64::MAX)
            .map(|row| row.map(|(key, _)| key))
            .collect::<MidgeResult<Vec<_>>>()?;

        // Assert
        let mut want = vec![
            bytes::Bytes::from_static(b"a"),
            bytes::Bytes::from_static(b"z"),
        ];
        if reverse {
            want.reverse();
        }
        assert_eq!(keys, want, "reverse={reverse}");
    }
    Ok(())
}
