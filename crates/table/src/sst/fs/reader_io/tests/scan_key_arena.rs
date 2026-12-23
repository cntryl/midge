//! A budgeted scan decodes one restart interval into a key arena that is
//! reserved once, not grown through a series of doublings that briefly hold
//! two arenas' worth of budget.

use super::*;

const KEY_LEN: usize = 100;

fn long_key(index: usize) -> Vec<u8> {
    let mut key = format!("{index:04}").into_bytes();
    key.resize(KEY_LEN, b'k');
    key
}

#[test]
fn should_hold_one_key_arena_when_decoding_an_interval_of_long_keys() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    let factory = crate::sst::FsSstFactoryIo::new(fs.clone(), 64 * 1024);
    let mut writer = factory.create()?;
    for index in 0..32 {
        writer.add_sorted_with_meta(&long_key(index), Some(b"value"), 1, EntryType::Put, None)?;
    }
    crate::sst::fs::finish_writer_to_path(writer, &directory.path().join("arena.sst"))?;
    let reader = SstFileIo::open("arena.sst", fs)?;
    let block = reader.read_block(&reader.index_entries()?.handle(0))?;
    let budget = ResourceBudget::new(1024 * 1024);

    // Act
    let decoded = {
        let mut scratch = super::state::ScanIntervalScratch::default();
        scratch.attach(&block)?;
        SstFileIo::decode_scan_interval(
            &block,
            reader.format_version,
            0,
            Some(&budget.clone().into()),
            &mut scratch,
        )?
    };

    // Assert: beyond what the decoded interval retains, the peak held only
    // the decoder's own copy of the current key.
    assert_eq!(decoded.len(), crate::sst::data_block::RESTART_INTERVAL);
    let transient = budget.peak() - budget.used();
    assert!(
        transient <= KEY_LEN,
        "decoding held {transient} transient bytes beyond the retained interval"
    );
    Ok(())
}
