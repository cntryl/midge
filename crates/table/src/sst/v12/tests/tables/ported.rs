use super::*;
use crate::sst::read_memory::{IdleReadMemory, ReadMemory, ReadShare};
use crate::sst::read_path_metrics::{DetachedSstReadObserver, SstReadObserver};
use cntryl_midge_core::codec::{
    compress_block_with_trailer, decompress_block_with_trailer, decompressed_size_with_trailer,
};
use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};

fn present_key(index: u64) -> Vec<u8> {
    format!("present/{index:08}").into_bytes()
}

fn tiny(key: Vec<u8>, sequence: u64, value: &[u8]) -> Point {
    Point {
        key,
        sequence,
        value: Some(value.to_vec()),
        expiration: None,
        op_type: EntryType::Put,
    }
}

fn metadata_key(index: u64) -> Vec<u8> {
    format!("tenant/{:04}/key/{index:08}", index / 7_000).into_bytes()
}

/// 50,000 rows, enough for a point index with many pages.
fn metadata_table() -> Object {
    table(
        (0..50_000_u64).map(|index| {
            tiny(
                metadata_key(index),
                index + 1,
                &index.to_le_bytes().repeat(4),
            )
        }),
        &[],
    )
}

fn metadata_value(index: u64) -> KeyState {
    KeyState::Value(
        Bytes::from(index.to_le_bytes().repeat(4)),
        index + 1,
        None,
        EntryType::Put,
    )
}

fn open_with(object: &Object, memory: ReadMemory) -> MidgeResult<Reader<'static>> {
    Reader::open(Box::new(object.clone()), [1; 16], 4, memory)
}

#[test]
fn should_reject_nearly_all_absent_keys_when_data_block_blooms_are_checked() {
    // Arrange
    const KEYS: u64 = 20_000;
    let object = table(
        (0..KEYS).map(|index| tiny(present_key(index), index + 1, b"v")),
        &[],
    );
    let reader = open_with(&object, ResourceBudget::new(8 * 1024 * 1024).into()).unwrap();
    let observer = Arc::new(DetachedSstReadObserver::default());
    reader.observe_reads(&observer);
    let probes = 100_000_u64;

    // Act: absent keys inside the key range, each against its candidate page.
    for probe in 0..probes {
        let key = format!("present/{:08}-absent", probe % (KEYS - 1)).into_bytes();
        assert_eq!(reader.get(&key, u64::MAX, 0).unwrap(), KeyState::Absent);
    }
    let metrics = observer.sst_metrics();
    let checked = metrics.bloom_checks();
    let passed = checked - metrics.bloom_rejects();

    // Assert: a 0.1% target leaves well under 0.25% false positives.
    assert!(checked >= probes, "only {checked} filters were checked");
    assert!(
        passed * 400 <= probes,
        "{passed} of {probes} absent probes passed their page bloom"
    );
    for index in 0..KEYS {
        assert_eq!(
            reader.get(&present_key(index), u64::MAX, 0).unwrap(),
            KeyState::Value(Bytes::from_static(b"v"), index + 1, None, EntryType::Put),
            "false negative for {index}"
        );
    }
}

#[test]
fn should_report_only_the_selected_malformed_bloom_when_the_leaf_is_cached() {
    // Arrange: damage the first filter in a leaf with several point blocks.
    // Keep the enclosing frame checksum valid so the reader examines it.
    let mut object = table((0..12_u32).map(|i| point(&i.to_be_bytes(), 7, 42)), &[]);
    let mut bytes = object.bytes.to_vec();
    let length = bytes.len();
    let root = Footer::decode(&bytes[length - FOOTER_SIZE..], length as u64, [1; 16])
        .unwrap()
        .points
        .unwrap();
    let start = usize::try_from(root.offset).unwrap();
    let checksum = start + usize::try_from(root.size).unwrap() - 4;
    assert_eq!(bytes[start + 9], CompressionAlgo::None as u8);
    let directory = start + FRAME_OVERHEAD - 4;
    assert_eq!(&bytes[directory..directory + 4], &[0; 4]);
    let count = u32::from_le_bytes(bytes[directory + 4..directory + 8].try_into().unwrap());
    assert!(count > 1);
    let records = u32::from_le_bytes(bytes[directory + 8..directory + 12].try_into().unwrap());
    let filter = directory + 16 + records as usize;
    bytes[filter..filter + 4].fill(0);
    let crc = crc32c::crc32c(&bytes[start..checksum]);
    bytes[checksum..checksum + 4].copy_from_slice(&crc.to_le_bytes());
    object.bytes = bytes.into();

    let open = || open_with(&object, ResourceBudget::new(1024 * 1024).into()).unwrap();

    // Act
    for reader in [open(), open().without_cache()] {
        let read_healthy = || reader.get(&11_u32.to_be_bytes(), u64::MAX, 0).unwrap();
        let healthy = read_healthy();
        let data_reads = reader.read_counts().1;
        let failures = [0, 1].map(|_| reader.get(&0_u32.to_be_bytes(), u64::MAX, 0));
        let after_failures = reader.read_counts().1;
        let repeated = read_healthy();

        // Assert: a good neighbor still works and the bad one fails before
        // reading its data block, including after a previous failure.
        assert!(matches!(&healthy, KeyState::Value(value, 7, None, _) if value[0] == 42));
        for damaged in failures {
            assert!(matches!(damaged, Err(MidgeError::Corruption(message))
                if message == "Bloom filter num_bits cannot be zero — data corruption detected"));
        }
        assert_eq!(after_failures, data_reads);
        assert_eq!(repeated, healthy);
    }
}

#[test]
fn should_charge_retained_bloom_bytes_when_streaming_construction_finishes_blocks() {
    // Arrange
    const KEYS: u64 = 20_000;
    let budget = ResourceBudget::new(1 << 30);
    let builder = Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let mut sink = Vec::new();
    let mut stream = builder.stream(&mut sink, &budget).unwrap();

    // Act
    for index in 0..KEYS {
        stream
            .push(tiny(present_key(index), index + 1, b"v"))
            .unwrap();
    }
    let per_key = budget.used() / usize::try_from(KEYS).unwrap();
    let mid_stream = budget.used();
    stream.finish(&[]).unwrap();

    // Assert: every finished page's retained fence and filter stays small.
    assert!(mid_stream > 0);
    assert!(
        per_key <= 8,
        "construction charges {per_key} bytes per key before finish"
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_load_only_the_point_partitions_touched_by_lookups() {
    // Arrange
    let object = metadata_table();
    let reader = open_with(&object, ResourceBudget::new(1024 * 1024).into()).unwrap();
    let on_open = reader.read_counts().0;

    // Act
    let first = reader.get(&metadata_key(0), u64::MAX, 0).unwrap();
    let after_first = reader.read_counts().0;
    let last = reader.get(&metadata_key(49_999), u64::MAX, 0).unwrap();

    // Assert
    assert_eq!(first, metadata_value(0));
    assert_eq!(last, metadata_value(49_999));
    assert_eq!(on_open, crate::sst::v12::TAIL_BYTES as u64);
    assert!(on_open < after_first);
    // The final partition can already be inside the charged tail.
    assert!(reader.read_counts().0 <= after_first + 32 * 1024);
    assert_eq!(
        reader
            .get(b"tenant/0003/key/00025000a", u64::MAX, 0)
            .unwrap(),
        KeyState::Absent
    );
}

struct NoIdleReads;

impl IdleReadMemory for NoIdleReads {
    fn idle_bytes(&self, _kind: ReadShare) -> usize {
        0
    }

    fn evict(&self, _kind: ReadShare) -> Option<usize> {
        None
    }
}

#[test]
fn should_scan_visible_version_when_the_read_pool_needs_overflow() {
    // Arrange
    let key = vec![b'k'; 128];
    let object = table(
        [
            tiny(key.clone(), 9, b"future"),
            tiny(key.clone(), 7, b"visible"),
        ],
        &[],
    );
    let root = ResourceBudget::new(512 * 1024);
    let reads = root.child(128 * 1024);
    let overflow = root.child_with_parent_headroom(128 * 1024, 64 * 1024);
    let idle: Arc<dyn IdleReadMemory> = Arc::new(NoIdleReads);
    let memory = ReadMemory::new(
        ReadShare::Metadata,
        reads.clone(),
        reads.clone(),
        Some(overflow.clone()),
        Arc::downgrade(&idle),
    );
    let reader = Arc::new(open_with(&object, memory).unwrap());
    let held = reads
        .reserve(reads.limit() - reads.used(), "concurrent reads")
        .unwrap();
    let base = root.used();

    // Act
    let mut scan = reader
        .raw_state_scan(Some(key.clone()), None, false, 7)
        .unwrap();
    let (found, state) = scan.next().expect("scan returns the visible row").unwrap();

    // Assert
    assert_eq!(found.as_ref(), key.as_slice());
    assert!(
        matches!(&state, KeyState::Value(value, 7, None, EntryType::Put) if value.as_ref() == b"visible")
    );
    assert!(overflow.used() > 0);
    drop((state, found, scan));
    assert_eq!(overflow.used(), 0);
    assert_eq!(root.used(), base);
    drop((reader, held));
    assert_eq!(root.used(), 0);
}

#[test]
fn should_not_cache_an_index_when_its_lease_borrows_engine_memory() {
    // Arrange: after the open, the read pool is taken so lookups must borrow.
    let object = metadata_table();
    let root = ResourceBudget::new(8 * 1024 * 1024);
    let pool = root.child(1024 * 1024);
    let idle: Arc<dyn IdleReadMemory> = Arc::new(NoIdleReads);
    let memory = ReadMemory::new(
        ReadShare::Metadata,
        pool.child(pool.limit()),
        pool.clone(),
        Some(root.child(root.limit())),
        Arc::downgrade(&idle),
    );
    let reader = open_with(&object, memory).unwrap();
    let held = pool
        .reserve(pool.limit() - pool.used(), "other reads")
        .unwrap();
    let base = root.used();
    let resident = reader.resident_bytes();
    let requests = || object.requests.load(Ordering::Relaxed);
    let on_open = requests();

    // Act
    assert_eq!(
        reader.get(&metadata_key(10), u64::MAX, 0).unwrap(),
        metadata_value(10)
    );
    let first = requests() - on_open;
    assert_eq!(
        reader.get(&metadata_key(10), u64::MAX, 0).unwrap(),
        metadata_value(10)
    );
    let second = requests() - on_open - first;

    // Assert: nothing borrowed stays with the reader after the lookup.
    assert!(first > 0);
    assert_eq!(second, first, "a borrowed page was cached");
    assert_eq!(root.used(), base);
    assert_eq!(reader.resident_bytes(), resident);
    drop((reader, held));
    assert_eq!(root.used(), 0);
}

#[test]
fn should_charge_retained_metadata_near_its_footprint_after_index_load() {
    // Arrange
    let object = metadata_table();
    let budget = ResourceBudget::new(16 * 1024 * 1024);
    let reader = open_with(&object, budget.clone().into()).unwrap();

    // Act
    for index in (0..50_000).step_by(1_000) {
        assert_eq!(
            reader.get(&metadata_key(index), u64::MAX, 0).unwrap(),
            metadata_value(index)
        );
    }
    let footprint = reader.resident_bytes();
    let charged = budget.used();
    drop(reader);

    // Assert: never under-charged, and within a quarter plus fixed overhead.
    assert!(
        footprint > 80 * 1024,
        "resident metadata is {footprint} bytes"
    );
    assert!(
        charged >= footprint,
        "charged {charged} < footprint {footprint}"
    );
    assert!(
        charged <= footprint + footprint / 4 + 8192,
        "charged {charged} for a {footprint}-byte footprint"
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_admit_readers_sized_by_their_footprint_when_one_pool_serves_many() {
    // Arrange: one table opened by many independent readers.
    let object = metadata_table();
    let probe = open_with(&object, ResourceBudget::new(1024 * 1024).into()).unwrap();
    probe.get(&metadata_key(10), u64::MAX, 0).unwrap();
    let footprint = probe.resident_bytes();
    drop(probe);
    let per_reader = footprint + footprint / 4 + 8192;
    let readers = 8;
    // Headroom for the last open's transient decode reservation.
    let budget = ResourceBudget::new(per_reader * readers + footprint * 4);
    let share: ReadMemory = budget.clone().into();

    // Act
    let opened = (0..readers)
        .map(|_| open_with(&object, share.clone()).unwrap())
        .collect::<Vec<_>>();

    // Assert
    for reader in &opened {
        assert_eq!(
            reader.get(&metadata_key(10), u64::MAX, 0).unwrap(),
            metadata_value(10)
        );
    }
    drop(opened);
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_preserve_zero_sequence_states_in_both_scan_directions() {
    // Arrange
    let mut expired = tiny(b"c".to_vec(), 0, b"expired");
    expired.expiration = Some(1);
    let deleted = Point {
        key: b"d".to_vec(),
        sequence: 0,
        value: None,
        expiration: None,
        op_type: EntryType::Delete,
    };
    let object = table(
        [
            tiny(b"a".to_vec(), 0, b"value"),
            tiny(b"b".to_vec(), 0, b""),
            expired,
            deleted,
        ],
        &[],
    );
    let reader = open_with(&object, ResourceBudget::new(1024 * 1024).into()).unwrap();
    let scan = |reverse| {
        reader
            .state_scan(None, None, reverse, 0, 2)
            .unwrap()
            .collect::<MidgeResult<Vec<_>>>()
            .unwrap()
    };

    // Act
    let forward = scan(false);
    let mut reverse = scan(true);
    reverse.reverse();

    // Assert
    assert_eq!(forward.len(), 4);
    assert_eq!(forward, reverse);
    for (key, state) in &forward {
        assert_eq!(&reader.get(key, 0, 2).unwrap(), state);
    }
    assert!(
        matches!(&forward[0].1, KeyState::Value(value, 0, None, EntryType::Put) if value.as_ref() == b"value")
    );
    assert!(
        matches!(&forward[1].1, KeyState::Value(value, 0, None, EntryType::Put) if value.is_empty())
    );
    assert_eq!(forward[2].1, KeyState::Tombstone(0));
    assert_eq!(forward[3].1, KeyState::Tombstone(0));
}

#[test]
fn should_roundtrip_maximum_decoded_entry_when_rows_are_pushed_owned_or_borrowed() {
    // Arrange
    let value = vec![b'v'; cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE - 34];
    let builder = Builder {
        table: [1; 16],
        family: 4,
        page_bytes: 4096,
        compression: CompressionPolicy::Fixed(CompressionAlgo::Lz4),
    };

    for borrowed in [false, true] {
        let budget = ResourceBudget::new(1 << 30);
        let mut bytes = Vec::new();
        let mut stream = builder.stream(&mut bytes, &budget).unwrap();

        // Act
        if borrowed {
            stream
                .push_borrowed(b"key", Some(&value), 1, EntryType::Put, Some(u64::MAX))
                .unwrap();
        } else {
            let mut row = tiny(b"key".to_vec(), 1, &value);
            row.expiration = Some(u64::MAX);
            stream.push(row).unwrap();
        }
        stream.finish(&[]).unwrap();
        let object = Object {
            bytes: bytes.into(),
            requests: Arc::new(AtomicUsize::new(0)),
        };
        let reader = open_with(&object, ResourceBudget::new(1 << 30).into()).unwrap();

        // Assert
        assert!(
            matches!(reader.get(b"key", u64::MAX, 0).unwrap(), KeyState::Value(actual, ..) if actual.as_ref() == value.as_slice()),
            "borrowed={borrowed}"
        );
    }
}

#[test]
fn should_bound_zstd_allocation_by_reserved_decoded_size() {
    // Arrange
    let encoded = compress_block_with_trailer(
        &[b'v'; 512],
        &CompressionPolicy::Fixed(CompressionAlgo::Zstd3),
    )
    .unwrap();
    let reserved = decompressed_size_with_trailer(&encoded).unwrap();

    // Act
    let decoded = decompress_block_with_trailer(&encoded)
        .unwrap()
        .try_into_mut()
        .unwrap();

    // Assert
    assert!(
        decoded.capacity() <= reserved,
        "reserved {reserved}, actual retained allocation {}",
        decoded.capacity()
    );
}

fn stored_table(directory: &tempfile::TempDir) -> RealFs {
    let object = table(
        (0..64_u32).map(|index| point(&index.to_be_bytes(), 7, 2)),
        &[],
    );
    std::fs::write(directory.path().join("table.sst"), &object.bytes).unwrap();
    RealFs::new(directory.path()).unwrap()
}

#[test]
fn should_fail_raw_cursor_before_decoded_block_exceeds_compaction_pool() {
    // Arrange: the pool fits the open table but not its first data page.
    let directory = tempfile::tempdir().unwrap();
    let fs = stored_table(&directory);
    let path = directory.path().join("table.sst");
    let budget = ResourceBudget::new(1 << 20);
    let file = fs.open_read(&FsPath::new("table.sst")).unwrap();
    let reader = Reader::open(file, [1; 16], 4, budget.clone().into()).unwrap();
    let held = budget
        .reserve(
            budget.limit() - budget.used() - 2048,
            "other compaction work",
        )
        .unwrap();

    // Act
    let result = reader
        .raw_version_cursor(None, None)
        .and_then(|mut cursor| cursor.next().expect("cursor reports resource failure"));

    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert!(path.is_file(), "a refused read must retain the table");
    drop((result, held));
    assert_eq!(budget.used(), 0);
}

#[test]
fn should_fail_compaction_open_before_sst_metadata_exceeds_pool() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let fs = stored_table(&directory);
    let path = directory.path().join("table.sst");
    let budget = ResourceBudget::new(64);
    let file = fs.open_read(&FsPath::new("table.sst")).unwrap();

    // Act
    let result = Reader::open(file, [1; 16], 4, budget.clone().into());

    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert!(
        path.is_file(),
        "metadata admission must retain the input table"
    );
    assert_eq!(budget.used(), 0);
}

fn bypass_scan(
    reader: &Arc<Reader<'static>>,
    reverse: bool,
) -> crate::sst::v12::SnapshotCursor<'static> {
    reader
        .raw_state_scan(None, None, reverse, u64::MAX)
        .unwrap()
        .with_cache_fill(crate::sst::cache::CacheFill::Bypass)
}

fn scan_table() -> Object {
    table(
        (0..2_000_u32).map(|index| point(&index.to_be_bytes(), u64::from(index) + 1, 7)),
        &[],
    )
}

#[test]
fn should_read_only_the_seek_block_given_bypass_scan_when_taking_first_row() {
    for reverse in [false, true] {
        // Arrange
        let object = scan_table();
        let reader =
            Arc::new(open_with(&object, ResourceBudget::new(8 * 1024 * 1024).into()).unwrap());
        let before = reader.read_counts().1;

        // Act
        let first = bypass_scan(&reader, reverse).next().transpose().unwrap();

        // Assert
        assert!(first.is_some(), "scan returned no row (reverse={reverse})");
        assert_eq!(
            reader.read_counts().1 - before,
            1,
            "opening the scan read more than its seek page (reverse={reverse})"
        );
    }
}

#[test]
fn should_serve_reopened_scan_from_cache_given_bypass_scan_when_scan_completed() {
    // Arrange: one complete pass over every page.
    let object = scan_table();
    let reader = Arc::new(open_with(&object, ResourceBudget::new(8 * 1024 * 1024).into()).unwrap());
    let rows = bypass_scan(&reader, false)
        .collect::<MidgeResult<Vec<_>>>()
        .unwrap();
    assert_eq!(rows.len(), 2_000);
    let warm = reader.read_counts().1;

    // Act
    let reopened = bypass_scan(&reader, false).next().transpose().unwrap();
    let after_reopen = reader.read_counts().1;
    reader.get(&1_999_u32.to_be_bytes(), u64::MAX, 0).unwrap();

    // Assert: the seek page was cached; the pages streamed past were not.
    assert!(reopened.is_some());
    assert_eq!(after_reopen, warm, "the reopened scan reread its seek page");
    assert_eq!(
        reader.read_counts().1,
        warm + 1,
        "a bypass scan cached the pages it streamed past"
    );
}
