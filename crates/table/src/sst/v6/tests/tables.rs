use super::*;
use cntryl_midge_core::io::{FsError, FsResult, ReadFile};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Object {
    bytes: Bytes,
    requests: AtomicUsize,
}

impl ReadFile for Object {
    fn len(&self) -> FsResult<u64> {
        Ok(self.bytes.len() as u64)
    }

    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let end = offset
            .checked_add(len)
            .filter(|end| *end <= self.len().unwrap())
            .ok_or_else(|| FsError::Corruption("read outside object".into()))?;
        Ok(self
            .bytes
            .slice(usize::try_from(offset).unwrap()..usize::try_from(end).unwrap()))
    }
}

fn point(key: &[u8], sequence: u64, value: u8) -> Point {
    Point {
        key: key.to_vec(),
        sequence,
        value: Some(vec![value; 1024]),
        expiration: None,
        op_type: EntryType::Put,
    }
}

fn table(points: impl IntoIterator<Item = Point>, ranges: &[RangeTombstone]) -> Object {
    let mut bytes = Vec::new();
    Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut bytes, points, ranges)
    .unwrap();
    Object {
        bytes: bytes.into(),
        requests: AtomicUsize::new(0),
    }
}

#[test]
fn should_hide_older_versions_when_a_winner_expires_or_a_range_covers_it() {
    // Arrange
    let mut rows = vec![point(b"a", 7, 7), point(b"a", 4, 4), point(b"c", 1, 1)];
    rows[0].expiration = Some(20);
    let erased = RangeTombstone::new(b"b".to_vec(), b"d".to_vec(), 6);
    let object = table(rows, &[erased]);
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(&object, [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let expired = reader.get(b"a", 8, 20).unwrap();
    let older = reader.get(b"a", 5, 20).unwrap();
    let covered = reader.get(b"c", 8, 20).unwrap();
    let gap = reader.get(b"b", 8, 20).unwrap();

    // Assert
    assert_eq!(expired, KeyState::Tombstone(7));
    assert!(matches!(older, KeyState::Value(value, 4, None, _) if value[0] == 4));
    assert_eq!(covered, KeyState::Tombstone(6));
    assert_eq!(gap, KeyState::Tombstone(6));
    assert_eq!(reader.get(b"d", 8, 20).unwrap(), KeyState::Absent);
    assert_eq!(object.requests.load(Ordering::Relaxed), 1);
    assert!(Reader::open(&object, [1; 16], 5, pool.clone().into()).is_err());
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_find_visible_versions_across_partition_boundaries_under_pressure() {
    // Arrange
    let object = table(
        (1..=4096)
            .rev()
            .map(|seq| point(b"hot", seq, seq.to_le_bytes()[0])),
        &[],
    );
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(&object, [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let selected = reader.get(b"hot", 2501, 0).unwrap();
    let cold_cost = object.requests.load(Ordering::Relaxed);

    // Assert
    assert!(matches!(selected, KeyState::Value(_, 2501, None, _)));
    assert!(cold_cost <= 3, "{cold_cost} cold reads");
    for snapshot in [1, 1000, 4000, 515, 2000, 4096] {
        assert!(matches!(reader.get(b"hot", snapshot, 0).unwrap(),
            KeyState::Value(_, seq, None, _) if seq == snapshot));
    }
    assert_eq!(reader.get(b"hot", 0, 0).unwrap(), KeyState::Absent);
    drop(reader);
    assert!(pool.used() > 0, "returned value must pin its data");
    drop(selected);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_preserve_exclusive_endpoints_when_a_table_contains_only_range_deletes() {
    // Arrange
    let object = table(
        [],
        &[
            RangeTombstone::new(vec![0], vec![255], 3),
            RangeTombstone::new(vec![2], vec![7], 6),
        ],
    );
    let reader = Reader::open(&object, [1; 16], 4, ResourceBudget::new(128 * 1024).into()).unwrap();

    // Act
    let state = reader.get(&[7], 9, 0).unwrap();

    // Assert
    assert_eq!(state, KeyState::Tombstone(3));
    assert_eq!(reader.get(&[2], 7, 0).unwrap(), KeyState::Tombstone(6));
    assert_eq!(reader.get(&[2], 4, 0).unwrap(), KeyState::Tombstone(3));
    assert_eq!(reader.get(&[255], 9, 0).unwrap(), KeyState::Absent);
}
