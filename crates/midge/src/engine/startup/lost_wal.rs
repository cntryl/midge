//! Empty predecessor WAL for unsupported-format refusal fixtures.

use cntryl_midge_core::io::{Fs, FsPath};
use cntryl_midge_durability::wal::WAL_DIR;
use std::sync::Arc;

#[cfg(test)]
pub(in crate::engine) fn create_empty_wal_for_test(root: &Arc<dyn Fs>) {
    root.create_dir_all(&FsPath::new(WAL_DIR))
        .expect("create WAL directory");
    let wal = cntryl_midge_core::io::subdirectory(Arc::clone(root), WAL_DIR);
    crate::runtime::wal_history::WalHistory::open(wal, 1, 1).expect("create an empty WAL");
}
