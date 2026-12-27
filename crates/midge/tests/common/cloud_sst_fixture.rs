//! Inspect the files published by the filesystem-backed cloud simulator.

use std::collections::BTreeSet;
use std::path::Path;

/// List the `.sst` object names directly inside `dir` (non-recursive).
pub fn sst_object_names(dir: &Path) -> BTreeSet<String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return BTreeSet::new(),
        Err(error) => panic!("list SST objects {}: {error}", dir.display()),
    };
    entries
        .map(|entry| entry.expect("read SST object entry"))
        .filter(|entry| {
            entry
                .path()
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
        })
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect()
}

/// Count files nested anywhere under `root`, used to prove that the
/// filesystem-backed simulated cloud/local stores actually received or lost
/// data, rather than trusting a `get()` result alone.
pub fn count_files_recursive(root: &std::path::Path) -> usize {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => panic!("list data directory {}: {error}", root.display()),
    };
    let mut count = 0;
    for entry in entries {
        let entry = entry.expect("read data directory entry");
        let path = entry.path();
        if path.is_dir() {
            count += count_files_recursive(&path);
        } else {
            count += 1;
        }
    }
    count
}
