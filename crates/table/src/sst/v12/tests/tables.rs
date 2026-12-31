use super::*;
use cntryl_midge_core::io::{FsError, FsResult, ReadFile};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use std::sync::atomic::{AtomicUsize, Ordering};

mod memory;
mod ported;
mod ports;

#[derive(Clone)]
struct Object {
    bytes: Bytes,
    requests: Arc<AtomicUsize>,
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
        requests: Arc::new(AtomicUsize::new(0)),
    }
}

#[test]
fn should_inspect_both_indexes_without_fetching_the_data_pages_until_requested() {
    // Arrange
    let mut rows = (1..=2048_u32)
        .map(|n| point(&n.to_be_bytes(), 7, 2))
        .collect::<Vec<_>>();
    rows[4].expiration = Some(23);
    let deletion = RangeTombstone::new(vec![1], vec![2], 12);
    let object = table(rows, &[deletion]);
    let memory = ResourceBudget::new(512 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, memory.clone().into()).unwrap();

    // Act
    let properties = reader.properties().unwrap();
    let mut points = 0;
    let mut ranges = 0;
    reader
        .visit_index(|entry| {
            match entry.boundary {
                Boundary::Point { upper, .. } => {
                    assert_eq!(upper.len(), 4);
                    points += 1;
                }
                Boundary::Range { start, end, .. } => {
                    assert_eq!(start, &[1]);
                    assert_eq!(end, &[2]);
                    ranges += 1;
                }
            }
            Ok(true)
        })
        .unwrap();

    // Assert
    assert_eq!(properties.points, 2048);
    assert_eq!(properties.ranges, 1);
    assert_eq!(properties.earliest_expiry, Some(23));
    assert_eq!((properties.min_sequence, properties.max_sequence), (7, 12));
    assert_eq!(&properties.lower[..], &1_u32.to_be_bytes());
    assert_eq!(&properties.upper[..], &[2]);
    assert!(points > 1);
    assert_eq!(ranges, 1);
    assert_eq!(properties.data_pages, points + ranges);
    assert_eq!(reader.read_counts().1, 0);
    reader
        .visit_index(|entry| {
            let block = reader.read_indexed(&entry)?;
            assert_eq!(block.ordinal, entry.ordinal());
            assert_ne!(block.data(), &[] as &[u8]);
            Ok(false)
        })
        .unwrap();
    assert_eq!(reader.read_counts().1, 1);
    drop(reader);
    assert!(memory.used() > 0);
    drop(properties);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_hide_older_versions_when_a_winner_expires_or_a_range_covers_it() {
    // Arrange
    let mut rows = vec![point(b"a", 7, 7), point(b"a", 4, 4), point(b"c", 1, 1)];
    rows[0].expiration = Some(20);
    let erased = RangeTombstone::new(b"b".to_vec(), b"d".to_vec(), 6);
    let object = table(rows, &[erased]);
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();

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
    assert!(Reader::open(Box::new(object.clone()), [1; 16], 5, pool.clone().into()).is_err());
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_honor_a_fixed_codec_for_small_point_indexes() {
    for (compression, expected) in [
        (CompressionPolicy::default(), CompressionAlgo::None),
        (
            CompressionPolicy::Fixed(CompressionAlgo::Lz4),
            CompressionAlgo::Lz4,
        ),
    ] {
        // Arrange
        let builder = Builder {
            table: [1; 16],
            family: 4,
            page_bytes: 4096,
            compression,
        };
        let rows = (0..72_u32).map(|i| point(&i.to_be_bytes(), 7, 42));
        let mut bytes = Vec::new();

        // Act
        let footer = builder.write(&mut bytes, rows, &[]).unwrap();
        let handle = footer.points.unwrap();
        let offset = usize::try_from(handle.offset).unwrap();
        let index = &bytes[offset..offset + usize::try_from(handle.size).unwrap()];

        // Assert
        assert_eq!(index[9], expected.to_u8());
        let memory = ResourceBudget::new(4096).into();
        let page = decode_frame(index, Kind::PointIndex, None, &memory).unwrap();
        assert!(page.data().len() >= 256);
    }
}

#[test]
fn should_keep_a_single_routing_root_when_long_fences_would_add_a_read() {
    // Arrange
    // With 1 KiB keys, one parent fence per 4 KiB leaf would spill the
    // routing level out of the tail. Probe the first leaf, far from the tail.
    let key = |i: u32| {
        let mut key = [0; 1024];
        key[..4].copy_from_slice(&i.to_be_bytes());
        key
    };
    let object = table((0..1024).map(|i| point(&key(i), 7, 42)), &[]);
    let budget = ResourceBudget::new(384 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, budget.into())
        .unwrap()
        .without_cache();

    // Act
    let first = reader.get(&key(0), 7, 0).unwrap();

    // Assert
    assert!(matches!(first, KeyState::Value(value, 7, ..) if value[..] == [42; 1024]));
    assert_eq!(object.requests.load(Ordering::Relaxed), 3);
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
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();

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
fn should_match_point_lookups_when_identical_versions_continue_across_index_partitions() {
    // Arrange: enough equal-sequence rows to cross point pages and leaf
    // directories. An older snapshot seeks past all of those rows directly.
    let versions = (0..4096).map(|_| point(b"hot", 7, 7));
    let object = table(
        versions.chain([point(b"hot", 5, 5), point(b"next", 6, 6)]),
        &[RangeTombstone::new(b"aa".to_vec(), b"c".to_vec(), 4)],
    );
    let pool = ResourceBudget::new(4 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into())
        .unwrap()
        .without_cache();
    assert!(reader.point_index_depth().unwrap() > 0);
    let keys = [b"hot".as_slice(), b"next", b"b"];

    for snapshot in [7, 6, 4] {
        // Act
        let before = reader.read_counts().1;
        let mut actual = Vec::new();
        assert!(reader
            .try_batch_raw_states(&keys, snapshot, |_, state, cover, blocks| {
                actual.push((state, cover, blocks));
                Ok(())
            })
            .unwrap());
        let decodes = reader.read_counts().1 - before;

        // Assert
        let expected = keys.map(|key| reader.raw_state_at_with_stats(key, snapshot).unwrap());
        assert_eq!(actual, expected);
        assert_eq!(
            actual[2].1,
            Some(4),
            "a Bloom miss still sees range deletions"
        );
        if snapshot == 7 {
            assert!(
                decodes > 1000,
                "the equal-sequence run reaches later directories"
            );
        } else {
            assert!(
                decodes < 4,
                "older snapshots seek directly to their visible versions"
            );
        }
    }
    drop(reader);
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
    let reader = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        ResourceBudget::new(128 * 1024).into(),
    )
    .unwrap();

    // Act
    let state = reader.get(&[7], 9, 0).unwrap();

    // Assert
    assert_eq!(state, KeyState::Tombstone(3));
    assert_eq!(reader.get(&[2], 7, 0).unwrap(), KeyState::Tombstone(6));
    assert_eq!(reader.get(&[2], 4, 0).unwrap(), KeyState::Tombstone(3));
    assert_eq!(reader.get(&[255], 9, 0).unwrap(), KeyState::Absent);
}

#[test]
fn should_refuse_a_short_interior_restart_interval_before_compaction() {
    // Arrange
    let rows = (0..17).map(|i| {
        let mut row = point(&[i], 1, 1);
        row.value = Some(vec![1]);
        row
    });
    let mut object = table(rows, &[]);
    let mut bytes = object.bytes.to_vec();
    let stored = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let crc_offset = 16 + stored;
    let restart = crc_offset - 8;
    let old = u32::from_le_bytes(bytes[restart..restart + 4].try_into().unwrap());
    // All entries have independent keys and the same encoded size.
    let early = old - old / 16;
    bytes[restart..restart + 4].copy_from_slice(&early.to_le_bytes());
    let checksum = crc32c::crc32c(&bytes[..crc_offset]);
    bytes[crc_offset..crc_offset + 4].copy_from_slice(&checksum.to_le_bytes());
    object.bytes = bytes.into();
    let pool = ResourceBudget::new(128 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let result = reader.verify();
    let raw = reader
        .raw_version_cursor(None, None)
        .unwrap()
        .collect::<MidgeResult<Vec<_>>>();

    // Assert
    assert!(matches!(raw, Err(MidgeError::Corruption(_))));
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_reject_a_false_restart_flag_before_publishing_a_history() {
    // Arrange
    let rows = (1..=17).rev().map(|seq| {
        let mut row = point(b"k", seq, 1);
        row.value = Some(vec![1]);
        row
    });
    let mut object = table(rows, &[]);
    let mut bytes = object.bytes.to_vec();
    let stored = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let crc_offset = 16 + stored;
    let flag = crc_offset - 5;
    assert_ne!(bytes[flag] & 0x80, 0);
    bytes[flag] &= 0x7f;
    let checksum = crc32c::crc32c(&bytes[..crc_offset]);
    bytes[crc_offset..crc_offset + 4].copy_from_slice(&checksum.to_le_bytes());
    object.bytes = bytes.into();
    let pool = ResourceBudget::new(128 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let result = reader.verify();
    let scans = [false, true].map(|reverse| {
        let states = reader
            .state_scan(None, None, reverse, u64::MAX, 0)
            .unwrap()
            .collect::<MidgeResult<Vec<_>>>();
        let walk = reader.visit_points(reverse, |_, _| Ok(true));
        (states, walk)
    });
    let raw = reader
        .raw_version_cursor(None, None)
        .unwrap()
        .collect::<MidgeResult<Vec<_>>>();

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert!(matches!(raw, Err(MidgeError::Corruption(_))));
    for (states, walk) in scans {
        assert!(matches!(states, Err(MidgeError::Corruption(_))));
        assert!(matches!(walk, Err(MidgeError::Corruption(_))));
    }
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_refuse_an_incorrect_fence_even_if_the_frame_checksum_matches() {
    // Arrange
    let mut object = table([point(b"key", 1, 1)], &[]);
    let mut bytes = object.bytes.to_vec();
    let footer = Footer::decode(
        &bytes[bytes.len() - FOOTER_SIZE..],
        bytes.len() as u64,
        [1; 16],
    )
    .unwrap();
    let handle = footer.points.unwrap();
    let start = usize::try_from(handle.offset).unwrap();
    let end = start + usize::try_from(handle.size).unwrap() - 4;
    let offset = bytes[start..end]
        .windows(3)
        .position(|s| s == b"key")
        .unwrap();
    bytes[start + offset] = b'z';
    let crc = crc32c::crc32c(&bytes[start..end]);
    bytes[end..end + 4].copy_from_slice(&crc.to_le_bytes());
    object.bytes = bytes.into();
    let reader = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        ResourceBudget::new(128 * 1024).into(),
    )
    .unwrap();

    // Act
    let result = reader.verify();

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
}

#[test]
fn should_write_the_same_v12_bytes_when_sorted_rows_arrive_one_at_a_time() {
    // Arrange
    let mut rows: Vec<_> = (0..4096_u32)
        .map(|i| point(&i.to_be_bytes(), 4, 42))
        .collect();
    rows.insert(5, rows[5].clone());
    let ranges = [RangeTombstone::new(vec![0], vec![255], 5)];
    let expected = table(rows.clone(), &ranges);
    let builder = Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let pool = ResourceBudget::new(2 * 1024 * 1024);
    let mut bytes = vec![];
    let mut writer = builder.stream(&mut bytes, &pool).unwrap();

    // Act
    for row in rows {
        writer.push(row).unwrap();
    }
    let emitted = writer.bytes_written();
    let footer = writer.finish(&ranges).unwrap();

    // Assert
    assert!(emitted > 4 * 1024 * 1024);
    assert_eq!(footer.length, bytes.len() as u64);
    assert_eq!(expected.bytes.as_ref(), bytes);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_preserve_large_values_when_adaptive_compression_cannot_fit_the_writer_budget() {
    // Arrange
    let pool = ResourceBudget::new(576 * 1024);
    let builder = Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::default(),
    };
    let mut bytes = vec![];
    let value = vec![7; 256 * 1024];
    let mut writer = builder.stream(&mut bytes, &pool).unwrap();

    // Act
    writer.push(point(b"a", 1, 1)).unwrap();
    writer
        .push_borrowed(b"b", Some(&value), 9, EntryType::Put, Some(42))
        .unwrap();
    writer.push(point(b"c", 2, 2)).unwrap();
    writer.finish(&[]).unwrap();

    // Assert
    assert!((2 * value.len()..=pool.limit()).contains(&pool.peak()));
    assert_eq!(pool.used(), 0);
    let object = Object {
        bytes: bytes.into(),
        requests: Arc::new(AtomicUsize::new(0)),
    };
    let reader = Reader::open(
        Box::new(object),
        [1; 16],
        4,
        ResourceBudget::new(1024 * 1024).into(),
    )
    .unwrap();
    reader.verify().unwrap();
    assert!(
        matches!(reader.get(b"b", 9, 41).unwrap(), KeyState::Value(v, 9, Some(42), _) if v[..] == value)
    );
    assert_eq!(reader.get(b"b", 9, 42).unwrap(), KeyState::Tombstone(9));
}

#[test]
fn should_disallow_finishing_after_a_conflicting_row_or_exhausted_budget() {
    for (budget, value) in [(1024 * 1024, 1), (4096, 42)] {
        // Arrange
        let builder = Builder {
            table: [1; 16],
            family: 4,
            page_bytes: 4096,
            compression: CompressionPolicy::None,
        };
        let pool = ResourceBudget::new(budget);
        let mut bytes = vec![];
        let mut writer = builder.stream(&mut bytes, &pool).unwrap();

        // Act
        let result = writer
            .push(point(b"k", 7, 42))
            .and_then(|()| writer.push(point(b"k", 7, value)));
        let finish = writer.finish(&[]);

        // Assert
        assert!(result.is_err());
        assert!(finish.is_err());
        assert_eq!(bytes, [] as [u8; 0]);
        assert_eq!(pool.used(), 0);
    }
}

#[test]
fn should_stream_physical_versions_within_compaction_memory_across_partition_boundaries() {
    // Arrange
    let mut rows = (0..4096_u32)
        .map(|i| point(&i.to_be_bytes(), 4, 42))
        .collect::<Vec<_>>();
    let key = 2048_u32.to_be_bytes();
    let mut expired = point(&key, 7, 12);
    expired.expiration = Some(1);
    let mut deleted = point(&key, 9, 0);
    deleted.op_type = EntryType::Delete;
    deleted.value = None;
    rows.splice(2048..2048, [deleted, expired]);
    let object = table(rows, &[RangeTombstone::new(vec![0], vec![255], 10)]);
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let mut cursor = reader
        .raw_version_cursor(Some(key.to_vec()), Some(2050_u32.to_be_bytes().to_vec()))
        .unwrap();
    let first = cursor.next().unwrap().unwrap();
    let remaining = cursor.collect::<MidgeResult<Vec<_>>>().unwrap();

    // Assert
    assert_eq!(first.key, key);
    assert_eq!(first.seq, 9);
    assert!(first.is_tombstone && first.value.is_none());
    assert_eq!(remaining.len(), 3);
    assert_eq!(remaining[0].expiration, Some(1));
    assert_eq!(remaining[0].value.as_deref(), Some(&[12; 1024][..]));
    assert_eq!(remaining[1].seq, 4);
    assert_eq!(remaining[2].key, 2049_u32.to_be_bytes());
    assert!(object.requests.load(Ordering::Relaxed) < 12);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_return_one_visible_version_when_a_key_spans_distinct_sequence_pages() {
    // Arrange
    let mut rows = vec![point(b"a", 1, 1)];
    rows.extend((1..=20).rev().map(|sequence| point(b"b", sequence, 2)));
    rows.push(point(b"c", 1, 3));
    let object = table(rows, &[]);
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    reader.verify().unwrap();
    assert!(reader.properties().unwrap().data_pages > 3);

    // Act
    for snapshot in [1, 11, 20] {
        for reverse in [false, true] {
            let scan = reader.state_scan(None, None, reverse, snapshot, 0).unwrap();
            let visible: Vec<_> = scan
                .map(|item| match item.unwrap() {
                    (key, KeyState::Value(_, sequence, ..)) => (key[0], sequence),
                    _ => panic!("expected a visible value"),
                })
                .collect();

            // Assert
            let mut expected = [(b'a', 1), (b'b', snapshot), (b'c', 1)];
            if reverse {
                expected.reverse();
            }
            assert_eq!(visible, expected, "snapshot={snapshot}, reverse={reverse}");
        }
    }
}

#[test]
fn should_keep_the_compaction_cursor_failed_after_a_corrupt_page() {
    // Arrange
    let mut object = table((0..512_u32).map(|i| point(&i.to_be_bytes(), 4, 42)), &[]);
    let mut bytes = object.bytes.to_vec();
    bytes[32] ^= 1;
    object.bytes = bytes.into();
    let pool = ResourceBudget::new(256 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();

    // Act
    let mut cursor = reader.raw_version_cursor(None, None).unwrap();
    let first = cursor.next().unwrap();
    let second = cursor.next().unwrap();
    drop(cursor);

    // Assert
    assert!(matches!(first, Err(MidgeError::Corruption(_))));
    assert!(matches!(second, Err(MidgeError::Corruption(_))));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_stream_raw_versions_in_both_directions_when_a_scan_crosses_partitions() {
    // Arrange
    let object = table(
        (0..4096_u32).map(|i| point(&i.to_be_bytes(), 4, 42)),
        &[RangeTombstone::new(vec![0], vec![255], 5)],
    );
    let pool = ResourceBudget::new(512 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();
    let mut seen = Vec::new();
    let mut ranges = Vec::new();

    // Act
    reader.verify().unwrap();
    for reverse in [false, true] {
        reader
            .visit_points(reverse, |key, state| {
                assert!(matches!(state, KeyState::Value(_, 4, None, _)));
                seen.push(u32::from_be_bytes(key.try_into().unwrap()));
                Ok(true)
            })
            .unwrap();
    }
    reader
        .visit_ranges(true, |row| {
            ranges.push(row.seq);
            Ok(true)
        })
        .unwrap();

    // Assert
    assert_eq!(seen, (0..4096).chain((0..4096).rev()).collect::<Vec<_>>());
    assert_eq!(ranges, vec![5]);
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_reuse_verified_pages_until_eviction_when_read_memory_is_bounded() {
    // Arrange
    let object = table((0..4096_u32).map(|i| point(&i.to_be_bytes(), 4, 42)), &[]);
    let pool = ResourceBudget::new(224 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();
    let key = 12_u32.to_be_bytes();
    let value = reader.get(&key, 4, 0).unwrap();
    let first = object.requests.load(Ordering::Relaxed);

    // Act
    assert_eq!(reader.get(&key, 4, 0).unwrap(), value);
    let second = object.requests.load(Ordering::Relaxed);
    for i in (0..4096_u32).step_by(47) {
        assert_eq!(reader.get(&i.to_be_bytes(), 4, 0).unwrap(), value);
    }
    let before = object.requests.load(Ordering::Relaxed);
    let reloaded = reader.get(&key, 4, 0).unwrap();

    // Assert
    assert_eq!(first, second, "reloaded a hot partition or page");
    assert!(object.requests.load(Ordering::Relaxed) > before);
    assert_eq!(reloaded, value);
    drop((reader, reloaded, value));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_stop_reading_when_a_reverse_consumer_cancels() {
    // Arrange
    let object = table((0..4096_u32).map(|i| point(&i.to_be_bytes(), 4, 42)), &[]);
    let reader = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        ResourceBudget::new(256 * 1024).into(),
    )
    .unwrap();
    let mut seen = vec![];

    // Act
    reader
        .visit_points(true, |key, _| {
            seen.push(key.to_vec());
            Ok(false)
        })
        .unwrap();

    // Assert
    assert_eq!(seen, vec![4095_u32.to_be_bytes()]);
    assert!(object.requests.load(Ordering::Relaxed) <= 3);
}
