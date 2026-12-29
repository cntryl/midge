#[path = "fixtures/layout.rs"]
mod layout;

use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use cntryl_midge_table::sst::v6;
use layout::{key, Fixture, Reader, KEYS, TABLE};
use std::sync::Arc;

fn write_table(
    points: impl IntoIterator<Item = v6::Point>,
    ranges: &[RangeTombstone],
) -> (tempfile::TempDir, RealFs, v6::Footer) {
    let dir = tempfile::tempdir().unwrap();
    let fs = RealFs::new(dir.path()).unwrap();
    let mut file = std::fs::File::create(dir.path().join("table.sst")).unwrap();
    let footer = v6::Builder {
        table: TABLE,
        family: 0,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut file, points, ranges)
    .unwrap();
    (dir, fs, footer)
}

fn point(key: Vec<u8>) -> v6::Point {
    v6::Point {
        key,
        sequence: 1,
        value: Some(vec![42; 1024]),
        op_type: EntryType::Put,
        expiration: None,
    }
}

#[test]
fn should_stream_a_full_scan_without_filling_the_random_read_cache() {
    // Arrange
    let (_dir, fs, _) = write_table((0..120).map(|id| point(key(id).to_vec())), &[]);
    let pool = ResourceBudget::new(96 * 1024);
    let file = fs.open_read(&FsPath::new("table.sst")).unwrap();
    let reader = v6::Reader::open(file, TABLE, 0, pool.clone().into()).unwrap();

    for reverse in [false, true] {
        // Act
        let scan = reader.state_scan(None, None, reverse, 1, 0).unwrap();
        let mut rows = 0;
        for row in scan {
            let (found, value) = row.unwrap();
            let expected = if reverse { 119 - rows } else { rows };
            assert_eq!(&found[..], &key(expected));
            assert!(matches!(value, KeyState::Value(bytes, 1, ..) if bytes.len() == 1024));
            rows += 1;
        }

        // Assert
        assert_eq!(rows, 120);
        assert!(
            pool.used() < 80 * 1024,
            "the completed scan pinned data pages"
        );
    }
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_reuse_external_roots_until_cache_admission_is_disabled() {
    // Arrange
    let range = RangeTombstone::new(vec![b'a'; 34 * 1024], vec![b'z'; 34 * 1024], 2);
    let (_dir, fs, footer) = write_table([point(vec![b'k'; 16 * 1024])], &[range]);
    let points = footer.points.unwrap();
    let ranges = footer.ranges.unwrap();
    let tail = v6::TAIL_BYTES as u64;
    assert!(points.offset < footer.length - tail);
    assert!(ranges.offset < footer.length - tail);
    let pool = ResourceBudget::new(1024 * 1024);
    let file = fs.open_read(&FsPath::new("table.sst")).unwrap();
    let reader = v6::Reader::open(file, TABLE, 0, pool.clone().into()).unwrap();
    let before = pool.used();

    // Act
    assert_eq!(reader.get(b"\xff", 2, 0).unwrap(), KeyState::Absent);
    let first = reader.read_counts();
    assert_eq!(reader.get(b"\xff", 2, 0).unwrap(), KeyState::Absent);

    // Assert
    assert_eq!(first, (tail + points.size + ranges.size, 0, 0));
    assert_eq!(reader.read_counts(), first);
    assert!(pool.used() > before);
    let reader = reader.without_cache();
    assert_eq!(pool.used(), before);
    assert_eq!(reader.get(b"\xff", 2, 0).unwrap(), KeyState::Absent);
    assert_eq!(reader.read_counts().0, first.0 + points.size + ranges.size);
    assert_eq!(pool.used(), before);
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_match_snapshot_rows_when_scanning_across_partitions_and_version_runs() {
    // Arrange
    let fixture = Fixture::new(8 * 1024);
    let Reader::V5(control) = fixture.open(false) else {
        unreachable!()
    };
    let control = Arc::new(control);
    let pool = ResourceBudget::new(384 * 1024);
    let reader = fixture.with_budget(pool.clone()).without_cache();
    let before = pool.used();
    let history = fixture.history.to_vec();
    let covered = key(KEYS * 2 + 1).to_vec();
    let expires = key(KEYS * 2 + 2).to_vec();
    let cases = [
        (None, None, u64::MAX, 20),
        (Some(history.clone()), None, 9, 20),
        (Some(history.clone()), Some(covered.clone()), 1, 0),
        (Some(covered), Some(expires), 8, 19),
        (Some(history.clone()), Some(history), 9, 20),
        (None, None, 0, 0),
    ];
    for (start, end, snapshot, now) in cases {
        for reverse in [false, true] {
            // Act
            let expected = control.state_scan(start.clone(), end.clone(), reverse, snapshot, now);
            let actual = reader
                .state_scan(start.clone(), end.clone(), reverse, snapshot, now)
                .unwrap();

            // Assert
            let mut actual = actual;
            for row in expected {
                assert_eq!(actual.next().unwrap().unwrap(), row.unwrap());
            }
            assert!(actual.next().is_none());
            drop(actual);
            assert_eq!(pool.used(), before);
        }
    }
}

#[test]
fn should_release_the_seek_path_when_a_snapshot_scan_is_cancelled() {
    // Arrange
    let fixture = Fixture::new(8 * 1024);
    let pool = ResourceBudget::new(384 * 1024);
    let reader = fixture.with_budget(pool.clone()).without_cache();
    let before = pool.used();
    let first = key(KEYS);
    let after = key(KEYS + 64);

    for reverse in [false, true] {
        // Act
        let pages = reader.read_counts().1;
        let mut scan = reader
            .state_scan(
                Some(first.to_vec()),
                Some(after.to_vec()),
                reverse,
                u64::MAX,
                0,
            )
            .unwrap();
        let (found, state) = scan.next().unwrap().unwrap();
        drop(scan);

        // Assert
        let expected = if reverse { key(KEYS + 62) } else { first };
        assert_eq!(&found[..], &expected);
        assert!(matches!(state, KeyState::Value(..)));
        assert!(reader.read_counts().1 - pages <= 2);
        assert!(pool.used() > before, "a returned value pins its page");
        drop((found, state));
        assert_eq!(pool.used(), before);
    }
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_bound_metadata_reads_for_dispersed_probes_without_cache_admission() {
    // Arrange
    let fixture = Fixture::new(32 * 1024);
    let control = fixture.open(false);
    let budget = ResourceBudget::new(384 * 1024);
    let reader = fixture.with_budget(budget.clone()).without_cache();
    let tail = budget.used();
    let probes = &fixture.probes[..32];

    // Act
    let before = reader.read_counts().0;
    for key in probes {
        let state = reader.get(key, u64::MAX, 0).unwrap();
        assert_eq!(state, control.get(key, u64::MAX).0);
    }
    let traffic = reader.read_counts().0 - before;

    // Assert
    // This fixture has ordinary 16-byte keys and fits a single routing root
    // in the tail. Allow one 4 KiB metadata read per lookup on average.
    assert!(traffic <= 4096 * probes.len() as u64, "{traffic} bytes");
    assert_eq!(budget.used(), tail);
    drop(reader);
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_preserve_probe_results_when_reopening_the_layout_after_eviction() {
    for page in [8, 16, 32, 64] {
        check_eviction(page * 1024);
    }
}

fn check_eviction(page: usize) {
    // Arrange
    let fixture = Fixture::new(page);
    let budget = ResourceBudget::new(384 * 1024 + page * 4);
    let control = fixture.open(false);
    assert!(fixture.size(true) > budget.limit() as u64);
    assert!(control.metadata_bytes() > 0);

    // Act
    for _ in 0..2 {
        let reader = fixture.with_budget(budget.clone());
        let first = reader.get(&fixture.probes[0], u64::MAX, 0).unwrap();
        for probe in &fixture.probes {
            let state = reader.get(probe, u64::MAX, 0).unwrap();
            assert_eq!(state, control.get(probe, u64::MAX).0);
        }
        let (_, before, decoded) = reader.read_counts();
        let again = reader.get(&fixture.probes[0], u64::MAX, 0).unwrap();

        // Assert
        assert_eq!(first, again);
        assert!(
            reader.read_counts().1 > before,
            "dispersed reads must evict"
        );
        assert!(decoded > budget.limit() as u64);
        assert!(matches!(
            reader.get(&fixture.history, 1, 0).unwrap(),
            KeyState::Value(_, 1, ..)
        ));
        assert_eq!(
            reader.get(&key(KEYS * 2 + 1), 9, 20).unwrap(),
            KeyState::Tombstone(9)
        );
        assert_eq!(
            reader.get(&key(KEYS * 2 + 2), 9, 20).unwrap(),
            KeyState::Tombstone(8)
        );
        drop((reader, first, again));
        assert_eq!(budget.used(), 0);
    }
}
