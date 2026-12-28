use super::*;

const VERSIONS: u64 = 8192;

fn value_for(sequence: u64) -> Vec<u8> {
    format!("value-{sequence:08}").into_bytes()
}

fn version_heavy_reader(directory: &tempfile::TempDir) -> MidgeResult<SstFileIo> {
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(fs.clone(), 4096);
    let mut writer = factory.create()?;
    writer.add_sorted_with_meta(b"a/before", Some(b"before"), 1, EntryType::Put, None)?;
    for sequence in (1..=VERSIONS).rev() {
        // Every 97th version is a tombstone so runs mix both kinds.
        if sequence.is_multiple_of(97) {
            writer.add_sorted_with_meta(b"m/hot", None, sequence, EntryType::Delete, None)?;
        } else {
            let value = value_for(sequence);
            writer.add_sorted_with_meta(b"m/hot", Some(&value), sequence, EntryType::Put, None)?;
        }
    }
    writer.add_sorted_with_meta(b"z/after", Some(b"after"), 1, EntryType::Put, None)?;
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join("versions.sst"))?;
    SstFileIo::open("versions.sst", fs)
}

fn expected_state(sequence: u64) -> KeyState {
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
fn should_read_only_the_first_block_when_the_latest_version_is_visible() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let reader = version_heavy_reader(&directory)?;
    let blocks = reader.index_entries()?.len();
    assert!(blocks > 32, "fixture must span many blocks, got {blocks}");

    // Act
    let (state, read_stats) = reader.get_raw_state_at_with_stats(b"m/hot", u64::MAX)?;

    // Assert: the predecessor block plus the key's first block at most.
    assert_eq!(state, expected_state(VERSIONS));
    assert!(
        read_stats.blocks_read <= 3,
        "latest version read {} blocks of {blocks}",
        read_stats.blocks_read
    );
    Ok(())
}

#[test]
fn should_seek_old_snapshots_without_reading_newer_version_pages() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = version_heavy_reader(&directory)?;
    super::point_layout::repack(&source, "versions.trial")?;
    let reader = super::point_layout::PartitionedReader::open(
        "versions.trial",
        cntryl_midge_core::io::real::test_root(directory.path()),
    )?;

    // Act
    let oldest = reader.get(b"m/hot", 1)?;
    let latest = reader.get(b"m/hot", u64::MAX)?;

    // Assert
    assert_eq!(oldest, (expected_state(1), 1));
    assert_eq!(latest.0, expected_state(VERSIONS));
    for sequence in [0, 97, VERSIONS / 2, VERSIONS - 1] {
        let expected = source.get_raw_state_at_with_stats(b"m/hot", sequence)?.0;
        assert_eq!(reader.get(b"m/hot", sequence)?.0, expected);
    }
    assert_eq!(reader.get(b"m/miss", u64::MAX)?.0, KeyState::Absent);
    Ok(())
}

#[test]
fn should_reject_a_damaged_filter_partition_when_first_accessed() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = version_heavy_reader(&directory)?;
    super::point_layout::repack(&source, "versions.trial")?;
    let last = source.index_entries()?.iter().last().expect("data page").1;
    let path = directory.path().join("versions.trial");
    let mut bytes = std::fs::read(&path)?;
    // The first leaf immediately follows the copied data frames.
    bytes[usize::try_from(last.offset + last.size).unwrap() + 4] ^= 1;
    std::fs::write(path, bytes)?;

    // Act
    let reader = super::point_layout::PartitionedReader::open(
        "versions.trial",
        cntryl_midge_core::io::real::test_root(directory.path()),
    )?;
    let outcome = reader.get(b"m/hot", 1);

    // Assert
    assert!(matches!(outcome, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_reject_conflicting_versions_across_trial_page_boundaries() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = straddling_duplicate_reader(&directory, &vec![b'y'; 3000])?;
    super::point_layout::repack(&source, "dup.trial")?;
    let reader = super::point_layout::PartitionedReader::open(
        "dup.trial",
        cntryl_midge_core::io::real::test_root(directory.path()),
    )?;

    // Act
    let conflicting = reader.get(b"dup", u64::MAX);

    // Assert
    assert!(matches!(conflicting, Err(MidgeError::Corruption(_))));
    assert_eq!(
        reader.get(b"dup", 99)?.0,
        source.get_raw_state_at_with_stats(b"dup", 99)?.0
    );
    Ok(())
}

#[test]
fn should_return_exact_versions_when_snapshots_select_middle_and_oldest_versions() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let reader = version_heavy_reader(&directory)?;

    for snapshot in [VERSIONS, VERSIONS - 1, VERSIONS / 2, 97, 98, 2, 1] {
        // Act
        let (state, _) = reader.get_raw_state_at_with_stats(b"m/hot", snapshot)?;

        // Assert
        assert_eq!(state, expected_state(snapshot), "snapshot {snapshot}");
    }
    assert_eq!(
        reader.get_raw_state_at_with_stats(b"m/hot", 0)?.0,
        KeyState::Absent
    );
    assert_eq!(
        reader.get_raw_state_at_with_stats(b"z/after", u64::MAX)?.0,
        KeyState::Value(Bytes::from_static(b"after"), 1, None, EntryType::Put)
    );
    Ok(())
}

fn straddling_duplicate_reader(
    directory: &tempfile::TempDir,
    second: &[u8],
) -> MidgeResult<SstFileIo> {
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(fs.clone(), 4096);
    let mut writer = factory.create()?;
    let first = vec![b'x'; 3000];
    writer.add_sorted_with_meta(b"dup", Some(&first), 100, EntryType::Put, None)?;
    writer.add_sorted_with_meta(b"dup", Some(second), 100, EntryType::Put, None)?;
    writer.add_sorted_with_meta(b"dup", Some(b"older"), 99, EntryType::Put, None)?;
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join("dup.sst"))?;
    let reader = SstFileIo::open("dup.sst", fs)?;
    assert!(
        reader.index_entries()?.len() >= 2,
        "duplicates must straddle a block boundary"
    );
    Ok(reader)
}

#[test]
fn should_report_conflicting_duplicates_when_equal_sequences_straddle_a_block_boundary(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let reader = straddling_duplicate_reader(&directory, &vec![b'y'; 3000])?;

    // Act
    let result = reader.get_raw_state_at_with_stats(b"dup", u64::MAX);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    Ok(())
}

#[test]
fn should_accept_identical_duplicates_when_equal_sequences_straddle_a_block_boundary(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let reader = straddling_duplicate_reader(&directory, &vec![b'x'; 3000])?;

    // Act
    let (state, _) = reader.get_raw_state_at_with_stats(b"dup", u64::MAX)?;

    // Assert
    assert_eq!(
        state,
        KeyState::Value(Bytes::from(vec![b'x'; 3000]), 100, None, EntryType::Put)
    );
    Ok(())
}
