#[path = "fixtures/layout.rs"]
mod layout;

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::types::KeyState;
use layout::{key, Fixture, Reader, KEYS};
use std::sync::Arc;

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
fn should_seek_and_release_the_path_when_a_snapshot_scan_is_cancelled() {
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
