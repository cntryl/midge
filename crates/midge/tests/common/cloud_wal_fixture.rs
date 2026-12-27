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
        .shutdown(Duration::from_secs(5))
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

pub fn list_files_with_extension(dir: &Path, extension: &str) -> Vec<PathBuf> {
    list_files(dir)
        .into_iter()
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some(extension))
        .collect()
}

fn list_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_files(dir, &mut files);
    files
}

fn collect_files(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in
        fs::read_dir(dir).unwrap_or_else(|error| panic!("read_dir({}): {error}", dir.display()))
    {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_files(&path, files);
        } else {
            files.push(path);
        }
    }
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
        let files = list_files_with_extension(dir, "wal");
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
