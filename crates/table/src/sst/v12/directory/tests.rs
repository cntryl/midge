use super::*;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeError};

fn point_directory(depth: u32, fences: &[(Vec<u8>, u64)]) -> Directory {
    let rows = fences
        .iter()
        .enumerate()
        .map(|(index, (upper, sequence))| {
            let ordinal = u32::try_from(index).unwrap();
            (
                Fence::Point {
                    upper: upper.clone(),
                    sequence: *sequence,
                    bloom: Vec::new(),
                    continues: fences.get(index + 1) == Some(&fences[index]),
                },
                Child {
                    handle: BlockHandle::new(u64::from(ordinal) * 32, 32),
                    ordinal,
                },
            )
        })
        .collect::<Vec<_>>();
    let page = Page {
        data: encode(depth, &rows).unwrap().into(),
        ordinal: u32::try_from(rows.len()).unwrap(),
        cacheable: true,
    };
    Directory::parse(&page, u64::from(page.ordinal) * 32, true).unwrap()
}

#[test]
fn should_match_linear_seek_when_versions_span_multiple_restart_intervals() {
    // Arrange
    let mut fences = Vec::new();
    for suffix in 0_u8..48 {
        let mut key = vec![0xaa; 132];
        key.push(suffix * 2);
        let versions = if suffix == 13 { 41 } else { 1 };
        for sequence in (1..=versions).rev() {
            fences.push((key.clone(), sequence));
            if suffix == 13 && sequence == 39 {
                // Extend an identical internal fence across a restart.
                fences.push((key.clone(), sequence));
            }
        }
    }
    for depth in [0, 1] {
        let directory = point_directory(depth, &fences);
        let mut scratch = Vec::new();
        let mut targets = vec![Vec::new(), vec![0xaa; 132], vec![0xff]];
        for suffix in 0_u8..96 {
            let mut target = vec![0xaa; 132];
            target.push(suffix);
            targets.push(target);
        }
        for target in &targets {
            for snapshot in 0..=42 {
                // Act
                let found = directory.seek(target, snapshot, &mut scratch).unwrap();
                let hit = directory
                    .seek_point(target, snapshot, &mut scratch)
                    .unwrap();

                // Assert
                let expected = fences
                    .iter()
                    .position(|(key, seq)| key > target || (key == target && *seq <= snapshot))
                    .unwrap_or(fences.len());
                assert_eq!(found, expected, "depth={depth}, snapshot={snapshot}");
                if expected == fences.len() {
                    assert!(hit.is_none());
                } else {
                    let probe = hit.unwrap();
                    assert_eq!(probe.index, expected);
                    assert_eq!(probe.upper, fences[found].0);
                    assert_eq!(probe.record.sequence, fences[found].1);
                    assert_eq!(probe.record.child.ordinal as usize, found);
                    if let Some((next, sequence)) = fences.get(found + 1) {
                        let probe = directory.next_probe(found + 1, &mut scratch).unwrap();
                        assert_eq!(probe.upper, next);
                        assert_eq!(probe.record.sequence, *sequence);
                    }
                }
            }
        }
        if depth > 0 {
            assert_eq!(scratch.capacity(), 0);
        }
    }
}

#[test]
fn should_reject_a_shared_restart_when_the_search_scratch_holds_a_matching_prefix() {
    // Arrange
    let fences = (0..32).map(|i| (vec![b'a', i], 1)).collect::<Vec<_>>();
    let mut directory = point_directory(0, &fences);
    let mut records = directory.records.to_vec();
    records[directory.offset(RESTART_INTERVAL)] = 1;
    directory.records = records.into();
    let pool = ResourceBudget::new(64 * 1024);
    let memory = pool.clone().into();
    directory.prepare_point_search(&memory, pool.limit());
    let mut scratch = PointFenceScratch::new(&memory, directory.key_bound());
    scratch.replace_tail(0, &[b'a', 15]).unwrap();

    // Act
    let result = directory.seek_point_for_lookup(&[b'a', 16], u64::MAX, &mut scratch);

    // Assert
    assert_eq!(
        pool.used(),
        0,
        "invalid decoded fences must not be retained"
    );
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
}

#[test]
fn should_seek_the_same_fences_when_the_decoded_index_can_be_retained() {
    // Arrange
    let fences = std::iter::once((vec![b'k', 0], 1))
        .chain((1..=41).rev().map(|sequence| (vec![b'k', 2], sequence)))
        .chain(std::iter::once((vec![b'k', 4], 1)))
        .collect::<Vec<_>>();
    let pool = ResourceBudget::new(64 * 1024);
    let memory = pool.clone().into();
    for depth in [0, 1] {
        let mut directory = point_directory(depth, &fences);
        let held = pool.reserve(pool.limit(), "concurrent scan").unwrap();
        directory.prepare_point_search(&memory, pool.limit());
        assert_eq!(directory.retained_len(), directory.decoded_len());
        drop(held);
        let mut checked = PointFenceScratch::new(&memory, directory.key_bound());
        let fallback = directory
            .seek_point_for_lookup(b"k\x02", 17, &mut checked)
            .unwrap()
            .unwrap();
        assert_eq!(fallback.record.sequence, 17);
        directory.prepare_point_search(&memory, pool.limit());

        // Act and assert against the expected sorted fences.
        for key in [b"k\x00", b"k\x01", b"k\x02", b"k\x03", b"k\x05"] {
            for snapshot in [0, 1, 17, 41, u64::MAX] {
                let expected = fences.iter().position(|(fence, sequence)| {
                    fence.as_slice() > key.as_slice() || (fence == key && *sequence <= snapshot)
                });
                let found = directory
                    .seek_point_for_lookup(key, snapshot, &mut checked)
                    .unwrap();
                assert_eq!(found.as_ref().map(|probe| probe.index), expected);
                if let Some(found) = found {
                    let index = found.index;
                    assert_eq!(found.upper, fences[index].0);
                    assert_eq!(found.record.sequence, fences[index].1);
                    assert_eq!(found.record.child.ordinal as usize, index);
                    if let Some((key, sequence)) = fences.get(index + 1) {
                        let next = directory
                            .next_point_for_lookup(index + 1, &mut checked)
                            .unwrap();
                        assert_eq!(next.upper, key);
                        assert_eq!(next.record.sequence, *sequence);
                    }
                }
            }
        }
        assert!(pool.used() > 0, "decoded fences did not get retained");
        assert_eq!(
            pool.used(),
            directory.retained_len() - directory.decoded_len()
        );
        drop(directory);
        assert_eq!(pool.used(), 0);
    }
}

#[test]
fn should_charge_the_leaf_when_a_shared_fence_outgrows_inline_scratch() {
    // Arrange
    let short = vec![b'a'; 64];
    let mut long = short.clone();
    long.push(b'b');
    let directory = point_directory(0, &[(short.clone(), 3), (long.clone(), 2), (vec![b'z'], 1)]);
    let bound = directory.key_bound();
    let pool = ResourceBudget::new(bound);
    let memory = pool.clone().into();
    let mut scratch = PointFenceScratch::new(&memory, bound);
    let held = pool.reserve(bound, "concurrent scan").unwrap();

    // Act
    let first = directory
        .seek_point(&short, 3, &mut scratch)
        .unwrap()
        .unwrap();
    assert_eq!(first.upper, short);
    let blocked = directory.next_probe(1, &mut scratch);
    assert!(matches!(blocked, Err(MidgeError::ResourceLimit(_))));
    drop(held);
    let resumed = directory.next_probe(1, &mut scratch).unwrap();

    // Assert
    assert_eq!(resumed.upper, long);
    assert_eq!(resumed.record.sequence, 2);
    assert_eq!(resumed.record.child.ordinal, 1);
    let next = directory.next_probe(2, &mut scratch).unwrap();
    assert_eq!(next.upper, b"z");
    assert_eq!(pool.used(), bound);
    drop(scratch);
    assert_eq!(pool.used(), 0);
}
