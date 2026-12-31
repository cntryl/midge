use super::*;

mod read_ahead;

fn wide_key(id: u64) -> Vec<u8> {
    let mut key = vec![u8::try_from(id % 251).unwrap(); 1024];
    key[..8].copy_from_slice(&id.to_be_bytes());
    key
}

fn multilevel_table() -> Object {
    table(
        (0..6_000_u64).map(|index| Point {
            key: wide_key(index * 2),
            sequence: index + 1,
            value: Some(vec![u8::try_from(index % 251).unwrap(); 16]),
            expiration: None,
            op_type: EntryType::Put,
        }),
        &[],
    )
}

#[test]
fn should_release_warm_pages_when_a_snapshot_scan_needs_cursor_space() {
    // Arrange
    let object = table((0..2048_u32).map(|i| point(&i.to_be_bytes(), 7, 2)), &[]);
    let scan = |reader: &Reader<'_>| {
        reader
            .state_scan(None, None, false, u64::MAX, 0)?
            .try_fold(0, |count, row| row.map(|_| count + 1))
    };
    let reference = ResourceBudget::new(8 * 1024 * 1024);
    let uncached = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        reference.clone().into(),
    )
    .unwrap()
    .without_cache();
    assert_eq!(scan(&uncached).unwrap(), 2048);
    drop(uncached);
    let pool = ResourceBudget::new(8 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    for index in (0..2048_u32).step_by(8) {
        reader.get(&index.to_be_bytes(), u64::MAX, 0).unwrap();
    }
    assert!(pool.used() > reference.peak());
    let held = pool
        .reserve(pool.limit() - pool.used(), "concurrent reader")
        .unwrap();

    // Act
    let count = scan(&reader);
    drop(held);
    drop(reader);

    // Assert
    assert_eq!(count.unwrap(), 2048);
    assert_eq!(pool.used(), 0);
    assert_eq!(reference.used(), 0);
}

#[test]
fn should_release_cached_pages_when_an_overlapping_range_lookup_needs_decode_space() {
    // Arrange
    let ranges: Vec<_> = (1..=4096)
        .map(|sequence| RangeTombstone::new(vec![1], vec![2], sequence))
        .collect();
    let object = table([], &ranges);
    let reference = ResourceBudget::new(1024 * 1024);
    let uncached = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        reference.clone().into(),
    )
    .unwrap()
    .without_cache();
    let expected = uncached.raw_state_at(&[1], u64::MAX).unwrap();
    drop(uncached);
    let budget = ResourceBudget::new(reference.peak());
    let reader = Reader::open(Box::new(object), [1; 16], 4, budget.clone().into()).unwrap();

    // Act
    let actual = reader.raw_state_at(&[1], u64::MAX);
    drop(reader);

    // Assert
    assert_eq!(expected.1, Some(4096));
    assert_eq!(actual.unwrap(), expected);
    assert_eq!(budget.used(), 0);
    assert_eq!(reference.used(), 0);
}

#[test]
fn should_cache_child_directories_again_when_read_pressure_subsides() {
    // Arrange
    let pool = ResourceBudget::new(48 * 1024 * 1024);
    let reader = Reader::open(
        Box::new(multilevel_table()),
        [1; 16],
        4,
        pool.clone().into(),
    )
    .unwrap();
    let key = wide_key(4);
    assert!(matches!(
        reader.get(&key, u64::MAX, 0).unwrap(),
        KeyState::Value(_, 3, ..)
    ));
    let held = pool
        .reserve(pool.limit() - pool.used(), "concurrent scan")
        .unwrap();
    let pressured = reader.get(&wide_key(11_000), u64::MAX, 0);
    assert!(matches!(
        pressured,
        Ok(KeyState::Value(_, 5_501, ..)) | Err(MidgeError::ResourceLimit(_))
    ));
    drop(pressured);
    drop(held);

    // Act
    let first = reader.get(&key, u64::MAX, 0).unwrap();
    let before = reader.directory_validations();
    let next = reader.get(&key, u64::MAX, 0).unwrap();

    // Assert
    assert_eq!(next, first);
    assert_eq!(reader.directory_validations(), before);
    drop((first, next, reader));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_keep_warm_multilevel_probes_resident_when_only_leaf_scratch_fits() {
    // Arrange
    let object = multilevel_table();
    let requests = object.requests.clone();
    let pool = ResourceBudget::new(48 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    assert!(reader.point_index_depth().unwrap() >= 2);
    let miss = wide_key(3);
    let hit = wide_key(4);
    assert_eq!(reader.get(&miss, u64::MAX, 0).unwrap(), KeyState::Absent);
    assert_eq!(reader.read_counts().1, 0, "expected a Bloom rejection");
    let expected = reader.get(&hit, u64::MAX, 0).unwrap();
    assert!(matches!(expected, KeyState::Value(_, 3, ..)));
    let validations = reader.directory_validations();
    let reads = reader.read_counts();
    assert_eq!(reads.1, 1, "the warm hit must come from one cached page");
    let before = requests.load(Ordering::Relaxed);
    // Leave room for one compressed leaf's fences and a decoded data key.
    let scratch = directory::PARTITION + hit.len();
    let held = pool
        .reserve(pool.limit() - pool.used() - scratch, "concurrent scan")
        .unwrap();

    // Act
    let absent = reader.get(&miss, u64::MAX, 0);
    let found = reader.get(&hit, u64::MAX, 0).unwrap();

    // Assert
    assert_eq!(absent.unwrap(), KeyState::Absent);
    assert_eq!(found, expected);
    assert_eq!(reader.directory_validations(), validations);
    assert_eq!(reader.read_counts(), reads);
    assert_eq!(requests.load(Ordering::Relaxed), before);
    drop((held, expected, reader));
    assert_eq!(pool.used(), usize::try_from(reads.2).unwrap());
    assert!(matches!(&found, KeyState::Value(value, 3, ..) if value.as_ref() == [2; 16]));
    drop(found);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_keep_warm_short_point_reads_resident_when_only_the_data_key_fits() {
    // Arrange
    let object = table(
        (0..256_u32).map(|index| point(&(index * 2).to_be_bytes(), 7, 2)),
        &[],
    );
    let requests = object.requests.clone();
    let pool = ResourceBudget::new(2 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    let hit = 4_u32.to_be_bytes();
    let miss = 3_u32.to_be_bytes();
    assert!(matches!(
        reader.get(&hit, 7, 0).unwrap(),
        KeyState::Value(_, 7, ..)
    ));
    assert_eq!(reader.get(&miss, 7, 0).unwrap(), KeyState::Absent);
    let reads = reader.read_counts();
    let before = requests.load(Ordering::Relaxed);
    let held = pool
        .reserve(pool.limit() - pool.used() - hit.len(), "concurrent scan")
        .unwrap();

    // Act
    let found = reader.get(&hit, 7, 0).unwrap();
    let absent = reader.get(&miss, 7, 0).unwrap();

    // Assert
    assert!(matches!(&found, KeyState::Value(value, 7, ..) if value.as_ref() == [2; 1024]));
    assert_eq!(absent, KeyState::Absent);
    assert_eq!(reader.read_counts(), reads);
    assert_eq!(requests.load(Ordering::Relaxed), before);
    drop((held, found, reader));
    assert_eq!(pool.used(), 0);
}

/// Longer than the inline key buffer, so a warm lookup still has to reserve
/// memory and can be put under pressure.
fn long_key(index: u32) -> [u8; 80] {
    let mut key = [0; 80];
    key[76..].copy_from_slice(&index.to_be_bytes());
    key
}

#[test]
fn should_preserve_point_lookup_results_when_routing_is_reclaimed() {
    // Arrange
    let object = table(
        (0..4096_u32).map(|index| point(&long_key(index * 2), 7, 2)),
        &[],
    );
    let pool = ResourceBudget::new(16 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    assert!(reader.point_index_depth().unwrap() > 0);
    let probes = [long_key(0), long_key(8188), long_key(3)];
    let expected = probes.map(|key| reader.raw_state_at_with_stats(&key, 7).unwrap());
    assert!(matches!(expected[0].0, KeyState::Value(_, 7, ..)));
    assert!(matches!(expected[1].0, KeyState::Value(_, 7, ..)));
    assert_eq!(expected[2].0, KeyState::Absent);
    let reads = reader.read_counts();
    let warmed = probes.map(|key| reader.raw_state_at_with_stats(&key, 7).unwrap());
    let warm_reads = reader.read_counts();
    let resident = reader.resident_bytes();
    let held = pool
        .reserve(pool.limit() - pool.used(), "concurrent scan")
        .unwrap();

    // Act
    let pressured = reader.raw_state_at_with_stats(&probes[0], 7);
    let reclaimed = reader.resident_bytes();
    drop(held);
    let reloaded = probes.map(|key| reader.raw_state_at_with_stats(&key, 7).unwrap());

    // Assert
    assert!(reads.1 >= 2);
    assert_eq!(warm_reads, reads);
    assert_eq!(warmed, expected);
    assert_eq!(pressured.unwrap(), expected[0]);
    assert!(
        reclaimed < resident,
        "pressure must release the old routing cache"
    );
    assert_eq!(reloaded, expected);
    drop((reloaded, warmed, expected, reader));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_release_cached_page_backing_when_pressure_drains_pinned_readers() {
    // Arrange
    let object = table((0..512_u32).map(|index| point(&long_key(index), 7, 2)), &[]);
    let pool = ResourceBudget::new(8 * 1024 * 1024);
    let readers: Vec<_> = (0..3)
        .map(|_| Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap())
        .collect();
    let resident = || readers.iter().map(Reader::resident_bytes).sum::<usize>();
    for reader in &readers {
        for index in (0..512_u32).step_by(4) {
            assert!(matches!(
                reader.get(&long_key(index), 7, 0).unwrap(),
                KeyState::Value(_, 7, ..)
            ));
        }
        assert!(reader.read_counts().1 > 100);
    }
    let warm = resident();
    assert_eq!(pool.used(), warm);

    // Act: each retry must recover its own space while all readers stay open.
    for reader in &readers {
        let before = reader.resident_bytes();
        let held = pool
            .reserve(pool.limit() - pool.used(), "concurrent scan")
            .unwrap();
        let hit = reader.get(&long_key(0), 7, 0).unwrap();
        assert!(matches!(&hit, KeyState::Value(bytes, 7, ..) if bytes.as_ref() == [2; 1024]));
        drop((held, hit));
        assert!(reader.resident_bytes() < before);
    }
    let reclaimed = resident();

    // Assert
    assert!(reclaimed < warm);
    assert_eq!(pool.used(), reclaimed);
    for reader in &readers {
        let key = long_key(511);
        assert!(matches!(
            reader.get(&key, 7, 0).unwrap(),
            KeyState::Value(_, 7, ..)
        ));
        let reads = reader.read_counts();
        assert!(matches!(
            reader.get(&key, 7, 0).unwrap(),
            KeyState::Value(_, 7, ..)
        ));
        assert_eq!(reader.read_counts(), reads);
    }
    drop(readers);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_reuse_validated_child_directories_for_warm_multilevel_point_reads() {
    // Arrange
    let object = multilevel_table();
    let requests = object.requests.clone();
    let memory = ResourceBudget::new(48 * 1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, memory.into()).unwrap();
    let probes: Vec<_> = (0..64_u64)
        .flat_map(|step| {
            let index = step * 5_998 / 63;
            [
                (wide_key(index * 2), Some(index + 1)),
                (wide_key(index * 2 + 1), None),
            ]
        })
        .collect();
    let depth = reader.point_index_depth().unwrap();
    assert!(
        depth >= 2,
        "fixture unexpectedly has a shallow index: {depth}"
    );
    let read_probes = || {
        for (key, sequence) in &probes {
            let state = reader.get(key, u64::MAX, 0).unwrap();
            match sequence {
                Some(sequence) => assert!(matches!(
                    state,
                    KeyState::Value(_, found, ..) if found == *sequence
                )),
                None => assert_eq!(state, KeyState::Absent),
            }
        }
    };

    // Act
    let before = reader.directory_validations();
    read_probes();
    let after_cold = reader.directory_validations();
    let cold_reads = reader.read_counts();
    read_probes();

    // Assert
    assert!(
        after_cold - before > 1,
        "cold probes did not validate the multilevel point-index directories"
    );
    assert_eq!(
        reader.directory_validations(),
        after_cold,
        "warm probes reparsed already validated point-index directories"
    );
    assert_eq!(
        reader.read_counts(),
        cold_reads,
        "warm probes reread SST frames"
    );
    assert!(requests.load(Ordering::Relaxed) > 0);
}

#[test]
fn should_evict_idle_read_pages_without_repeating_verification_callbacks() {
    // Arrange
    let range = RangeTombstone::new(vec![1; 8192], vec![2; 8192], 17);
    let object = table(
        (0..2048_u32).map(|i| point(&i.to_be_bytes(), 7, 2)),
        std::slice::from_ref(&range),
    );
    let reference = ResourceBudget::new(512 * 1024);
    let uncached = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        reference.clone().into(),
    )
    .unwrap()
    .without_cache();
    uncached.verify().unwrap();
    drop(uncached);
    let pool = ResourceBudget::new(reference.peak());
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    assert!(matches!(
        reader.get(&[0; 4], 7, 0).unwrap(),
        KeyState::Value(_, 7, ..)
    ));
    let mut points = 0_u32;
    let mut ranges = 0;

    // Act
    let result = reader.verify_with(
        |key, _| {
            assert_eq!(key, points.to_be_bytes());
            points += 1;
            Ok(())
        },
        |row| {
            assert_eq!(row, &range);
            ranges += 1;
            Ok(())
        },
    );
    drop(reader);

    // Assert
    result.unwrap();
    assert_eq!((points, ranges), (2048, 1));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_release_the_final_point_page_before_verifying_range_pages() {
    // Arrange
    let mut row = point(&[0], 7, 42);
    row.value = Some(vec![42; 440 * 1024]);
    let range = RangeTombstone::new(vec![1; 60 * 1024], vec![2; 60 * 1024], 17);
    let object = table([row], std::slice::from_ref(&range));
    let pool = ResourceBudget::new(1024 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into())
        .unwrap()
        .without_cache();
    let mut points = 0;
    let mut ranges = 0;

    // Act
    let result = reader.verify_with(
        |key, state| {
            assert_eq!(key, &[0]);
            assert!(matches!(state, KeyState::Value(value, 7, ..) if value.len() == 440 * 1024));
            points += 1;
            Ok(())
        },
        |seen| {
            assert_eq!(seen, &range);
            ranges += 1;
            Ok(())
        },
    );
    drop(reader);

    // Assert
    result.unwrap();
    assert_eq!((points, ranges), (1, 1));
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_fit_a_shallow_range_scan_when_only_the_required_pages_fit() {
    // Arrange
    let range = RangeTombstone::new(vec![1; 8192], vec![2; 8192], 17);
    let object = table([], std::slice::from_ref(&range));
    let reference = ResourceBudget::new(512 * 1024);
    let uncached = Reader::open(
        Box::new(object.clone()),
        [1; 16],
        4,
        reference.clone().into(),
    )
    .unwrap()
    .without_cache();
    uncached.visit_ranges(false, |_| Ok(true)).unwrap();
    drop(uncached);
    let pool = ResourceBudget::new(reference.peak());
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    let mut visited = 0;

    // Act
    let result = reader.visit_ranges(false, |row| {
        assert_eq!(row, &range);
        visited += 1;
        Ok(true)
    });
    drop(reader);

    // Assert
    result.unwrap();
    assert_eq!(visited, 1);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_charge_retained_range_bounds_when_verifying_long_endpoints() {
    // Arrange
    let range = RangeTombstone::new(vec![1; 8192], vec![2; 8192], 17);
    let object = table([], std::slice::from_ref(&range));
    let pool = ResourceBudget::new(512 * 1024);
    let reader = Reader::open(Box::new(object.clone()), [1; 16], 4, pool.clone().into()).unwrap();
    reader
        .visit_ranges(false, |row| {
            assert_eq!(row, &range);
            Ok(true)
        })
        .unwrap();
    let scan_bytes = pool.peak();
    reader.verify().unwrap();
    drop(reader);
    assert_eq!(pool.used(), 0);

    // Act
    // A scan can release the endpoints with their page. Verification keeps
    // the table bounds while it checks subsequent pages and properties.
    let limited = ResourceBudget::new(scan_bytes);
    let reader = Reader::open(Box::new(object), [1; 16], 4, limited.clone().into()).unwrap();
    let retained = limited.used();
    let result = reader.verify();

    // Assert
    assert!(
        matches!(result, Err(MidgeError::ResourceLimit(_))),
        "{scan_bytes} bytes: {result:?}"
    );
    assert_eq!(limited.used(), retained);
    drop(reader);
    assert_eq!(limited.used(), 0);
}

#[test]
fn should_release_verification_bounds_when_the_next_range_page_exceeds_the_pool() {
    // Arrange
    let ranges = [
        RangeTombstone::new(vec![1; 2048], vec![2; 2048], 17),
        RangeTombstone::new(vec![3; 8192], vec![4; 8192], 18),
    ];
    let object = table([], &ranges);
    let pool = ResourceBudget::new(512 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    let retained = pool.used();
    let mut pressure = None;
    let mut visited = 0;

    // Act
    let result = reader.verify_with(
        |_, _| Ok(()),
        |row| {
            assert_eq!(row, &ranges[visited]);
            visited += 1;
            if visited == 1 {
                pressure = Some(pool.reserve(pool.limit() - pool.used(), "concurrent reader")?);
            }
            Ok(())
        },
    );

    // Assert
    assert!(
        matches!(result, Err(MidgeError::ResourceLimit(_))),
        "{result:?}"
    );
    assert_eq!(visited, 1);
    drop(pressure);
    assert_eq!(pool.used(), retained);
    reader.verify().unwrap();
    drop(reader);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_charge_retained_point_keys_during_publication_verification() {
    // Arrange
    let key = vec![3; 4096];
    let object = table([point(&key, 17, 42)], &[]);
    let pool = ResourceBudget::new(512 * 1024);
    let reader = Reader::open(Box::new(object), [1; 16], 4, pool.clone().into()).unwrap();
    let mut scan = 0;
    reader
        .visit_points(false, |seen, _| {
            assert_eq!(seen, key);
            scan = pool.used();
            Ok(true)
        })
        .unwrap();

    // Act
    let mut verifying = 0;
    reader
        .verify_with(
            |seen, _| {
                assert_eq!(seen, key);
                verifying = pool.used();
                Ok(())
            },
            |_| Ok(()),
        )
        .unwrap();
    drop(reader);

    // Assert
    assert!(scan > 0);
    assert!(
        verifying >= scan + key.len(),
        "scan {scan}, verification {verifying}"
    );
    assert_eq!(pool.used(), 0);
}
