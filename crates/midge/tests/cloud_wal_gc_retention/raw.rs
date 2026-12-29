//! Inspect verified V12 point and range pages in the selected cloud tables.
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};
use cntryl_midge_core::types::KeyState;
use cntryl_midge_table::sst::v12::Reader;
use std::path::Path;

pub(super) fn tombstone_sequences(root: &Path, engine: &cntryl_midge::Engine, cf: u32) -> Vec<u64> {
    let fs = RealFs::open_existing(root.join("cloud_store/sst")).unwrap();
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let mut sequences = Vec::new();
    for file in engine
        .metrics()
        .get_storage_layout()
        .unwrap()
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .filter(|file| file.cf_id == cf)
    {
        let suffix = file
            .name
            .strip_suffix(".sst")
            .unwrap()
            .rsplit_once('-')
            .unwrap()
            .1;
        let mut table = [0; 16];
        hex::decode_to_slice(suffix, &mut table).unwrap();
        let input = fs.open_read(&FsPath::new(&file.name)).unwrap();
        let reader = Reader::open(input, table, cf, memory.clone().into()).unwrap();
        reader.verify().unwrap();
        reader
            .visit_points(false, |_, state| {
                if let KeyState::Tombstone(sequence) = state {
                    sequences.push(sequence);
                }
                Ok(true)
            })
            .unwrap();
        reader
            .visit_ranges(false, |range| {
                sequences.push(range.seq);
                Ok(true)
            })
            .unwrap();
    }
    sequences.sort_unstable();
    sequences.dedup();
    sequences
}
