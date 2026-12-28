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

fn version_table(directory: &tempfile::TempDir) -> MidgeResult<()> {
    let rows = (1..=VERSIONS).rev().map(|sequence| {
        let deletion = sequence.is_multiple_of(97);
        crate::sst::v6::Point {
            key: b"m/hot".to_vec(),
            sequence,
            expiration: None,
            op_type: if deletion {
                EntryType::Delete
            } else {
                EntryType::Put
            },
            value: (!deletion).then(|| value_for(sequence)),
        }
    });
    let mut out = std::fs::File::create(directory.path().join("versions.v6"))?;
    crate::sst::v6::Builder {
        table: [2; 16],
        family: 1,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut out, rows, &[])?;
    Ok(())
}

fn open_versions(fs: &dyn Fs) -> MidgeResult<crate::sst::v6::Reader<'_>> {
    let file = fs
        .open_read(&FsPath::new("versions.v6"))
        .map_err(FsError::into_midge)?;
    crate::sst::v6::Reader::open(
        file,
        [2; 16],
        1,
        cntryl_midge_core::common::resource_budget::ResourceBudget::new(512 * 1024).into(),
    )
}

#[test]
fn should_seek_old_snapshots_without_reading_newer_version_pages() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = version_heavy_reader(&directory)?;
    version_table(&directory)?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let reader = open_versions(fs.as_ref())?;

    // Act
    let oldest = reader.get(b"m/hot", 1, 0)?;
    let pages = reader.read_counts().1;
    let latest = reader.get(b"m/hot", u64::MAX, 0)?;

    // Assert
    assert_eq!(oldest, expected_state(1));
    assert_eq!(pages, 1);
    assert_eq!(latest, expected_state(VERSIONS));
    for sequence in [0, 97, VERSIONS / 2, VERSIONS - 1] {
        let expected = source.get_raw_state_at_with_stats(b"m/hot", sequence)?.0;
        assert_eq!(reader.get(b"m/hot", sequence, 0)?, expected);
    }
    assert_eq!(reader.get(b"m/miss", u64::MAX, 0)?, KeyState::Absent);
    Ok(())
}

#[test]
fn should_reject_a_damaged_filter_partition_when_first_accessed() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    version_table(&directory)?;
    let path = directory.path().join("versions.v6");
    let mut bytes = std::fs::read(&path)?;
    let mut offset = 0;
    while bytes[offset + 8] == crate::sst::v6::Kind::Points as u8 {
        offset += crate::sst::v6::FRAME_OVERHEAD
            + u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
    }
    assert_eq!(bytes[offset + 8], crate::sst::v6::Kind::PointIndex as u8);
    bytes[offset + 16] ^= 1;
    std::fs::write(path, bytes)?;

    // Act
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let reader = open_versions(fs.as_ref())?;
    let outcome = reader.get(b"m/hot", u64::MAX, 0);

    // Assert
    assert!(matches!(outcome, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_reject_conflicting_versions_across_v6_page_boundaries() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = straddling_duplicate_reader(&directory, &vec![b'y'; 3000])?;
    let mut bytes = Vec::new();
    let rows = [100, 100, 99].map(|sequence| crate::sst::v6::Point {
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
    crate::sst::v6::Builder {
        table: [2; 16],
        family: 1,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut bytes, rows, &[])?;
    let second = crate::sst::v6::FRAME_OVERHEAD
        + u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let crc_at =
        second + 16 + u32::from_le_bytes(bytes[second..second + 4].try_into().unwrap()) as usize;
    bytes[second + 100] = b'y';
    let crc = crc32c::crc32c(&bytes[second..crc_at]);
    bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(directory.path().join("versions.v6"), bytes)?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let reader = open_versions(fs.as_ref())?;

    // Act
    let conflicting = reader.get(b"dup", u64::MAX, 0);

    // Assert
    assert!(matches!(conflicting, Err(MidgeError::Corruption(_))));
    assert!(reader.verify().is_err());
    assert_eq!(
        reader.get(b"dup", 99, 0)?,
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
