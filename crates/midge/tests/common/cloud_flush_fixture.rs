use cntryl_midge::Engine;
use std::collections::BTreeSet;

pub(super) const MIB: usize = 1024 * 1024;
pub(super) const PREFIX: &str = "flush-progress/";

pub(super) fn value(index: u32, len: usize) -> Vec<u8> {
    // Keep the actual upload large even when background compression is enabled.
    let mut state = index.wrapping_add(1);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

pub(super) fn selected_sst_names(engine: &Engine) -> BTreeSet<String> {
    engine
        .metrics()
        .get_storage_layout()
        .expect("selected storage layout")
        .levels
        .into_iter()
        .flat_map(|level| level.files)
        .map(|file| file.name)
        .collect()
}
