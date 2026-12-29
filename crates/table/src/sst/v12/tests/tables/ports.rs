//! Refusal, damage and version visibility guards over whole tables.

use super::*;

fn open(object: Object) -> MidgeResult<Reader<'static>> {
    Reader::open(
        Box::new(object),
        [1; 16],
        4,
        ResourceBudget::new(1024 * 1024).into(),
    )
}

fn object(bytes: Vec<u8>) -> Object {
    Object {
        bytes: bytes.into(),
        requests: Arc::new(AtomicUsize::new(0)),
    }
}

fn builder() -> Builder {
    Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
}

fn small_table() -> Vec<u8> {
    let rows = (0..12_u32).map(|i| point(&i.to_be_bytes(), 3, 9));
    let range = RangeTombstone::new(vec![1], vec![2], 5);
    table(rows, &[range]).bytes.to_vec()
}

const VERSIONS: u64 = 4096;

fn value_for(sequence: u64) -> Vec<u8> {
    format!("value-{sequence:08}").into_bytes()
}

/// One key with thousands of versions; every 97th is a deletion.
fn version_heavy() -> Object {
    let version = |key: &[u8], sequence: u64, value: Option<Vec<u8>>| Point {
        key: key.to_vec(),
        sequence,
        expiration: None,
        op_type: if value.is_some() {
            EntryType::Put
        } else {
            EntryType::Delete
        },
        value,
    };
    let hot = (1..=VERSIONS).rev().map(|sequence| {
        let value = (!sequence.is_multiple_of(97)).then(|| value_for(sequence));
        version(b"m/hot", sequence, value)
    });
    let rows = std::iter::once(version(b"a/before", 1, Some(b"before".to_vec())))
        .chain(hot)
        .chain([version(b"z/after", 1, Some(b"after".to_vec()))]);
    table(rows, &[])
}

fn expected(sequence: u64) -> KeyState {
    if sequence.is_multiple_of(97) {
        KeyState::Tombstone(sequence)
    } else {
        KeyState::Value(
            Bytes::from(value_for(sequence)),
            sequence,
            None,
            EntryType::Put,
        )
    }
}

#[test]
fn should_reject_every_single_bit_flip_when_a_whole_table_is_verified() {
    // Arrange
    let bytes = small_table();

    for index in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[index] ^= 1;

        // Act
        let result = open(object(damaged)).and_then(|reader| reader.verify());

        // Assert
        assert!(result.is_err(), "byte {index} of {}", bytes.len());
    }
}

#[test]
fn should_refuse_to_open_a_table_when_it_is_truncated_at_any_length() {
    // Arrange
    let bytes = small_table();

    for length in 0..bytes.len() {
        // Act
        let result = open(object(bytes[..length].to_vec()));

        // Assert
        assert!(result.is_err(), "length {length}");
    }
}

#[test]
fn should_refuse_a_table_when_its_footer_names_an_older_format() {
    let table = small_table();
    for (magic, version) in [
        (b"MDGESST5", 5_u16),
        (b"MDGESST6", 6),
        (b"MDGESST6", 12),
        (b"MDGSST12", 6),
    ] {
        // Arrange: a footer with an old magic or version and a valid checksum.
        let mut bytes = table.clone();
        let footer = bytes.len() - FOOTER_SIZE;
        bytes[footer + 80..footer + 88].copy_from_slice(magic);
        bytes[footer + 88..footer + 90].copy_from_slice(&version.to_le_bytes());
        let crc = crc32c::crc32c(&bytes[footer..footer + 92]);
        bytes[footer + 92..].copy_from_slice(&crc.to_le_bytes());

        // Act
        let result = open(object(bytes));

        // Assert
        assert!(matches!(
            result.err(),
            Some(MidgeError::CompatibilityError(_))
        ));
    }
}

#[test]
fn should_refuse_rows_when_keys_or_sequences_arrive_out_of_order() {
    for (first, second) in [
        ((b"b".as_slice(), 1), (b"a".as_slice(), 1)),
        ((b"a".as_slice(), 1), (b"a".as_slice(), 2)),
    ] {
        // Arrange
        let pool = ResourceBudget::new(1024 * 1024);
        let mut bytes = Vec::new();
        let mut writer = builder().stream(&mut bytes, &pool).unwrap();

        // Act
        let pushed = writer
            .push(point(first.0, first.1, 1))
            .and_then(|()| writer.push(point(second.0, second.1, 1)));
        let finished = pushed.and_then(|()| writer.finish(&[]).map(drop));

        // Assert
        assert!(
            matches!(finished, Err(MidgeError::InvalidArgument(_))),
            "{finished:?}"
        );
        assert_eq!(pool.used(), 0);
    }
}

#[test]
fn should_refuse_a_row_when_its_kind_or_size_cannot_be_stored() {
    // Arrange
    let merge = Point {
        op_type: EntryType::Merge,
        ..point(b"k", 1, 1)
    };
    let valueless = Point {
        value: None,
        ..point(b"k", 1, 1)
    };
    let oversized = Point {
        key: vec![0; MAX_DECOMPRESSED_BLOCK_SIZE],
        ..point(b"k", 1, 1)
    };

    for row in [merge, valueless, oversized] {
        let mut bytes = Vec::new();

        // Act
        let result = builder().write(&mut bytes, [row], &[]);

        // Assert
        assert!(result.is_err());
    }
}

#[test]
fn should_return_exact_versions_when_snapshots_select_middle_and_oldest_versions() {
    // Arrange
    let reader = open(version_heavy()).unwrap();

    for snapshot in [VERSIONS, VERSIONS - 1, VERSIONS / 2, 97, 98, 2, 1] {
        // Act
        let state = reader.get(b"m/hot", snapshot, 0).unwrap();

        // Assert
        assert_eq!(state, expected(snapshot), "snapshot {snapshot}");
    }
    assert_eq!(reader.get(b"m/hot", 0, 0).unwrap(), KeyState::Absent);
    assert_eq!(
        reader.get(b"m/miss", u64::MAX, 0).unwrap(),
        KeyState::Absent
    );
    assert!(matches!(
        reader.get(b"a/before", u64::MAX, 0).unwrap(),
        KeyState::Value(_, 1, ..)
    ));
}

#[test]
fn should_read_one_data_page_when_an_old_snapshot_skips_newer_versions() {
    // Arrange
    let reader = open(version_heavy()).unwrap().without_cache();

    // Act
    let oldest = reader.get(b"m/hot", 1, 0).unwrap();
    let pages = reader.read_counts().1;

    // Assert
    assert_eq!(oldest, expected(1));
    assert_eq!(pages, 1);
}

#[test]
fn should_reject_a_damaged_index_partition_when_it_is_first_accessed() {
    // Arrange: flip a byte in the first index frame, past all data pages.
    let source = version_heavy();
    let mut bytes = source.bytes.to_vec();
    let mut offset = 0;
    while bytes[offset + 8] == Kind::Points as u8 {
        offset += FRAME_OVERHEAD
            + u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
    }
    assert_eq!(bytes[offset + 8], Kind::PointIndex as u8);
    bytes[offset + 16] ^= 1;

    // Act
    let outcome = open(object(bytes)).and_then(|reader| reader.get(b"a/before", u64::MAX, 0));

    // Assert
    assert!(matches!(outcome, Err(MidgeError::Corruption(_))));
}

/// Three versions of one key, the first two at the same sequence and large
/// enough to fall on different pages.
fn straddling_duplicate() -> Vec<u8> {
    let rows = [100, 100, 99].map(|sequence| Point {
        key: b"dup".to_vec(),
        sequence,
        expiration: None,
        op_type: EntryType::Put,
        value: Some(if sequence == 100 {
            vec![b'x'; 3000]
        } else {
            b"older".to_vec()
        }),
    });
    let mut bytes = Vec::new();
    builder().write(&mut bytes, rows, &[]).unwrap();
    bytes
}

#[test]
fn should_accept_identical_duplicates_when_equal_sequences_straddle_a_block_boundary() {
    // Arrange
    let reader = open(object(straddling_duplicate())).unwrap();

    // Act
    let first = reader.raw_state_at_with_stats(b"dup", u64::MAX).unwrap();
    let warm = reader.raw_state_at_with_stats(b"dup", u64::MAX).unwrap();

    // Assert
    reader.verify().unwrap();
    assert_eq!(warm, first);
    assert_eq!(
        warm.0,
        KeyState::Value(Bytes::from(vec![b'x'; 3000]), 100, None, EntryType::Put)
    );
}

#[test]
fn should_reject_conflicting_versions_across_page_boundaries() {
    // Arrange: change one value on the second page and repair its checksum.
    let mut bytes = straddling_duplicate();
    let second = FRAME_OVERHEAD + u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let crc_at =
        second + 16 + u32::from_le_bytes(bytes[second..second + 4].try_into().unwrap()) as usize;
    bytes[second + 100] = b'y';
    let crc = crc32c::crc32c(&bytes[second..crc_at]);
    bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
    let reader = open(object(bytes)).unwrap();

    // Act
    let conflicting = reader.get(b"dup", u64::MAX, 0);

    // Assert
    assert!(matches!(conflicting, Err(MidgeError::Corruption(_))));
    assert!(reader.verify().is_err());
    assert!(matches!(
        reader.get(b"dup", 99, 0).unwrap(),
        KeyState::Value(value, 99, ..) if &value[..] == b"older"
    ));
}

#[cfg(unix)]
#[test]
fn should_finish_a_scan_from_its_open_handle_when_the_path_is_replaced_or_unlinked() {
    use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};

    for unlink in [true, false] {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("table.sst");
        std::fs::write(&path, small_table()).unwrap();
        let fs = RealFs::new(directory.path()).unwrap();
        let file = fs.open_read(&FsPath::new("table.sst")).unwrap();
        let reader =
            Reader::open(file, [1; 16], 4, ResourceBudget::new(1024 * 1024).into()).unwrap();
        let mut scan = reader.state_scan(None, None, false, u64::MAX, 0).unwrap();
        let first = scan.next().unwrap().unwrap();

        // Act
        if unlink {
            std::fs::remove_file(&path).unwrap();
        } else {
            let replacement = directory.path().join("replacement");
            std::fs::write(&replacement, b"not a table").unwrap();
            std::fs::rename(replacement, &path).unwrap();
        }
        let remaining = scan.collect::<MidgeResult<Vec<_>>>().unwrap();

        // Assert
        assert_eq!(&first.0[..], &0_u32.to_be_bytes());
        assert_eq!(remaining.len(), 11);
    }
}

#[test]
fn should_return_exact_rows_when_a_scan_crosses_pages_with_mixed_key_lengths() {
    // Arrange: alternate key lengths so a key rebuilt from the wrong prefix
    // of its predecessor shows up as a wrong row.
    let keys = (0..400_u32)
        .map(|index| {
            let mut key = format!("mixed/{index:04}").into_bytes();
            if index % 3 == 0 {
                key.resize(key.len() + 40 + index as usize % 7, b'z');
            }
            key
        })
        .collect::<Vec<_>>();
    let rows = keys
        .iter()
        .zip(1_u64..)
        .map(|(key, sequence)| point(key, sequence, 1));
    let reader = open(table(rows, &[])).unwrap();

    for (start, end) in [(0, 400), (37, 301), (0, 1), (250, 400)] {
        for reverse in [false, true] {
            // Act
            let found = reader
                .state_scan(
                    Some(keys[start].clone()),
                    keys.get(end).cloned(),
                    reverse,
                    u64::MAX,
                    0,
                )
                .unwrap()
                .map(|row| row.unwrap().0.to_vec())
                .collect::<Vec<_>>();

            // Assert
            let mut expected = keys[start..end].to_vec();
            if reverse {
                expected.reverse();
            }
            assert_eq!(found, expected, "{start}..{end} reverse={reverse}");
        }
    }
}
