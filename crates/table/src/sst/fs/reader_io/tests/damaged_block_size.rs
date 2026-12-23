//! Damage to the size a compressed block declares.

use super::*;

#[test]
fn should_report_corruption_when_a_damaged_block_claims_more_memory_than_the_pool(
) -> MidgeResult<()> {
    use cntryl_midge_core::common::resource_budget::ResourceBudget;
    // Arrange: a small compressed SST read with a 16 MiB pool.
    let directory = tempfile::tempdir()?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(Arc::clone(&fs), 4096)
        .with_compression_policy(CompressionPolicy::Fixed(CompressionAlgo::Lz4));
    let mut writer = factory.create()?;
    for index in 0..200_u64 {
        writer.add_sorted_with_meta(
            format!("key-{index:04}").as_bytes(),
            Some(&[b'v'; 100]),
            index + 1,
            EntryType::Put,
            None,
        )?;
    }
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join("damaged.sst"))?;
    let (_, handle) = SstFileIo::open("damaged.sst", fs.clone())?
        .index_entries()?
        .get(0)
        .map(|(key, handle)| (key.to_vec(), handle))
        .expect("SST has a data block");
    let path = directory.path().join("damaged.sst");
    let mut bytes = std::fs::read(&path)?;
    // The payload starts after the 4-byte frame length with its decoded size.
    bytes[usize::try_from(handle.offset).unwrap() + 4 + 3] ^= 0x02;
    std::fs::write(&path, bytes)?;
    let budget = ResourceBudget::new(16 * 1024 * 1024);

    // Act
    let read = SstFileIo::open("damaged.sst", fs.clone())?
        .with_data_budget(budget.clone())
        .get_raw_state_at_with_stats(b"key-0000", u64::MAX)
        .map(|(state, _)| state);
    let compaction = Box::new(SstFileIo::open_for_compaction(
        "damaged.sst",
        fs.clone(),
        budget.clone(),
    )?)
    .raw_version_cursor_with_budget(None, None, Some(budget))?
    .next()
    .expect("a damaged block ends the cursor with an error");

    // Assert
    assert!(matches!(read, Err(MidgeError::Corruption(_))), "{read:?}");
    assert!(
        matches!(compaction, Err(MidgeError::Corruption(_))),
        "{compaction:?}"
    );
    Ok(())
}
