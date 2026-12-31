//! Cloud WAL fixtures shared by normal recovery and injected upload failures.

use crate::common::{MidgeOptions, StorageMode};
use bytes::Bytes;
use cntryl_midge::{Engine, TransactionMode, WriteOptions};
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

pub fn cloud_db_path(opts: &MidgeOptions) -> PathBuf {
    match &opts.storage_mode {
        StorageMode::CloudBacked { local_cache_path } => local_cache_path.clone(),
        _ => panic!("expected cloud-backed storage mode"),
    }
}

pub fn shutdown_test_engine(mut engine: Engine) {
    engine
        .shutdown(Duration::from_secs(30))
        .expect("shut down cloud test engine");
}

pub fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
    engine
        .get_column_family("default")
        .expect("default column family")
}

pub fn put_default(engine: &Engine, key: &[u8], value: &[u8], opts: WriteOptions) {
    let default_cf = default_cf(engine);
    put_cf(engine, &default_cf, key, value, opts);
}

pub fn put_cf(
    engine: &Engine,
    cf: &cntryl_midge::ColumnFamilyHandle,
    key: &[u8],
    value: &[u8],
    opts: WriteOptions,
) {
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin write tx");
    tx.put(key.to_vec(), value.to_vec(), None)
        .expect("put value");
    tx.commit(opts).expect("commit value");
}

pub fn get_default(engine: &Engine, key: &[u8]) -> Option<Bytes> {
    let default_cf = default_cf(engine);
    get_cf_by_handle(engine, &default_cf, key)
}

pub fn get_cf_by_handle(
    engine: &Engine,
    cf: &cntryl_midge::ColumnFamilyHandle,
    key: &[u8],
) -> Option<Bytes> {
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read tx");
    tx.get(key).expect("get value")
}

/// Only sealed remote segments live directly under the WAL prefix.
pub fn remote_wal_segments(dir: &Path) -> Vec<PathBuf> {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|error| panic!("read_dir({}): {error}", dir.display()));
    let mut segments = entries
        .map(|entry| entry.expect("WAL entry").path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.split_once('-'))
                .is_some_and(|(segment, digest)| {
                    segment.len() == 20
                        && segment.parse::<u64>().is_ok()
                        && digest.len() == 64
                        && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
        })
        .collect::<Vec<_>>();
    segments.sort_unstable();
    segments
}

pub fn wait_for_remote_wal_count_at_least(dir: &Path, expected: usize) -> Vec<PathBuf> {
    wait_for_remote_wal_condition(dir, |files| files.len() >= expected)
}

pub fn wait_for_remote_wal_condition<F>(dir: &Path, predicate: F) -> Vec<PathBuf>
where
    F: Fn(&[PathBuf]) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let files = remote_wal_segments(dir);
        if predicate(&files) {
            return files;
        }

        assert!(
            Instant::now() < deadline,
            "timed out waiting for remote WAL condition; found: {files:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

pub fn reset_dir(dir: &Path) {
    match fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove cache {}: {error}", dir.display()),
    }
    fs::create_dir_all(dir).expect("recreate directory");
    assert!(fs::read_dir(dir).expect("list cold cache").next().is_none());
}
