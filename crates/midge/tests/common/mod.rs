#![allow(dead_code)]

pub mod crash;
pub mod metadata_fixtures;

/// Read the simulator's selected remote history independently of the cache.
pub fn selected_cloud_root(
    directory: &std::path::Path,
) -> cntryl_midge_durability::selection::Root {
    use cntryl_midge_storage::{cloud::CloudStorage, simulated::SimulatedCloud};
    use std::sync::Arc;
    use std::time::Duration;

    let timeout = Duration::from_secs(20);
    let objects = SimulatedCloud::Host(directory.join("cloud_store"))
        .open_existing()
        .unwrap()
        .expect("shared objects");
    selected_remote_root(Arc::new(CloudStorage::from_object_store(objects, timeout)))
}

pub fn selected_remote_root(
    cloud: std::sync::Arc<cntryl_midge_storage::cloud::CloudStorage>,
) -> cntryl_midge_durability::selection::Root {
    use cntryl_midge_core::OperationDeadline;
    use cntryl_midge_durability::selection::remote::{ControlStore, RemoteStores};
    use std::sync::Arc;

    let timeout = Duration::from_secs(20);
    let deadline = OperationDeadline::from_budget(timeout);
    let stores = RemoteStores::new(cloud.clone(), cloud.clone(), cloud);
    ControlStore::probe(
        stores,
        Arc::new(cntryl_midge::SystemClock),
        timeout,
        Duration::ZERO,
        &deadline,
    )
    .unwrap()
    .expect("claimed cloud")
    .read(&deadline)
    .expect("verified shared selection")
}

#[cfg(feature = "sqrzl-tests")]
use cntryl_midge_storage::test_support::sqrzl;

#[cfg(feature = "sqrzl-tests")]
pub fn prepare_sqrzl_namespace(provider: &cntryl_midge::CloudProviderConfig) -> Result<(), String> {
    sqrzl::require_sqrzl("discovery model");
    match provider {
        cntryl_midge::CloudProviderConfig::AwsS3(_) => Ok(()),
        cntryl_midge::CloudProviderConfig::S3Compatible(config) => {
            sqrzl::ensure_sqrzl_s3_bucket(config.bucket())
        }
        cntryl_midge::CloudProviderConfig::Gcs(config) => {
            sqrzl::ensure_sqrzl_gcs_bucket(config.bucket())
        }
        cntryl_midge::CloudProviderConfig::AzureBlob(config) => {
            sqrzl::ensure_sqrzl_azure_container(config.container())
        }
        cntryl_midge::CloudProviderConfig::OciObjectStorage(config) => {
            sqrzl::ensure_sqrzl_s3_bucket(config.bucket())
        }
    }
}

use cntryl_midge::{
    CloudWritePolicy, ColumnFamilyHandle, Engine, Goal, MemoryBudget, MidgeResult, OpenOptions,
    Storage, WorkloadProfile, WriteOptions,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone)]
pub enum StorageMode {
    Memory,
    LocalDisk { db_path: PathBuf },
    CloudBacked { local_cache_path: PathBuf },
}

#[derive(Clone)]
pub struct MidgeOptions {
    pub storage_mode: StorageMode,
    pub memtable_size: usize,
    pub enable_compaction: bool,
    pub transaction_memory_pool_bytes: Option<usize>,
    pub cloud_write_policy: Option<CloudWritePolicy>,
    pub simulated_cloud_local_storage_budget_bytes: Option<u64>,
    pub shutdown_cloud_drain_timeout: Option<Duration>,
}

impl Default for MidgeOptions {
    fn default() -> Self {
        Self {
            storage_mode: StorageMode::Memory,
            memtable_size: 64 * 1024 * 1024,
            enable_compaction: true,
            transaction_memory_pool_bytes: None,
            cloud_write_policy: None,
            simulated_cloud_local_storage_budget_bytes: None,
            shutdown_cloud_drain_timeout: None,
        }
    }
}

impl MidgeOptions {
    pub fn transaction_memory_pool_size(mut self, bytes: usize) -> Self {
        self.transaction_memory_pool_bytes = Some(bytes);
        self
    }

    pub fn with_cloud_write_policy(mut self, policy: CloudWritePolicy) -> Self {
        self.cloud_write_policy = Some(policy);
        self
    }

    pub fn with_simulated_cloud_local_storage_budget(mut self, bytes: u64) -> Self {
        self.simulated_cloud_local_storage_budget_bytes = Some(bytes);
        self
    }

    pub fn with_shutdown_cloud_drain_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_cloud_drain_timeout = Some(timeout);
        self
    }

    pub fn to_open_options(&self) -> OpenOptions {
        self.open_builder()
            .build()
            .expect("build test open options")
    }

    pub fn open_builder(&self) -> cntryl_midge::OpenOptionsBuilder {
        let storage = match &self.storage_mode {
            StorageMode::Memory => Storage::InMemory,
            StorageMode::LocalDisk { db_path } => Storage::Local {
                path: db_path.clone(),
            },
            StorageMode::CloudBacked { local_cache_path } => Storage::CloudSimulated {
                local_cache_path: local_cache_path.clone(),
                bucket: "test-bucket".to_string(),
                prefix: "test-prefix/".to_string(),
            },
        };

        let mut open_opts = match storage {
            Storage::InMemory => OpenOptions::in_memory(),
            Storage::Local { path } => OpenOptions::local(path),
            Storage::CloudSimulated {
                local_cache_path,
                bucket,
                prefix,
            } => OpenOptions::cloud_simulated(local_cache_path, bucket, prefix),
            Storage::Cloud { .. } => unreachable!("tests/common uses simulated cloud storage"),
        };

        open_opts = open_opts
            .memory_budget(MemoryBudget::Auto)
            .workload(WorkloadProfile::default())
            .goal(Goal::default())
            .background_compaction(self.enable_compaction)
            .with_memtable_size_limit(self.memtable_size)
            .with_memtable_flush_threshold(self.memtable_size);
        if let Some(bytes) = self.transaction_memory_pool_bytes {
            open_opts = open_opts.transaction_memory_pool_size(bytes);
        }
        if let Some(policy) = self.cloud_write_policy.clone() {
            open_opts = open_opts.cloud_write_policy(policy);
        }
        if let Some(bytes) = self.simulated_cloud_local_storage_budget_bytes {
            open_opts = open_opts.with_simulated_cloud_local_storage_budget(bytes);
        }
        #[cfg(feature = "failpoints")]
        if let Some(timeout) = self.shutdown_cloud_drain_timeout {
            open_opts = open_opts.shutdown_cloud_drain_timeout_for_testing(timeout);
        }
        open_opts
    }
}

pub fn all_storage_modes_new() -> Vec<&'static str> {
    vec!["memory", "local", "cloud"]
}

pub fn durable_storage_modes() -> &'static [&'static str] {
    &["local", "cloud"]
}

pub fn memory_storage_modes() -> Vec<&'static str> {
    vec!["memory"]
}

pub fn memory_opts() -> MidgeOptions {
    opts_for_mode("memory")
}

pub fn opts_for_mode(mode: &str) -> MidgeOptions {
    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    let unique_id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);

    match mode {
        "memory" => MidgeOptions {
            storage_mode: StorageMode::Memory,
            memtable_size: 64 * 1024,
            enable_compaction: false,
            transaction_memory_pool_bytes: None,
            cloud_write_policy: None,
            simulated_cloud_local_storage_budget_bytes: None,
            shutdown_cloud_drain_timeout: None,
        },
        "local" => {
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            let test_dir = PathBuf::from(format!(
                "target/tmp/midge_test_local_{}_{}_{}",
                std::process::id(),
                unique_id,
                timestamp
            ));
            let _ = std::fs::create_dir_all(&test_dir);
            MidgeOptions {
                storage_mode: StorageMode::LocalDisk { db_path: test_dir },
                memtable_size: 64 * 1024,
                enable_compaction: false,
                transaction_memory_pool_bytes: None,
                cloud_write_policy: None,
                simulated_cloud_local_storage_budget_bytes: None,
                shutdown_cloud_drain_timeout: None,
            }
        }
        "cloud" => {
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            let test_dir = PathBuf::from(format!(
                "target/tmp/midge_test_cloud_{}_{}_{}",
                std::process::id(),
                unique_id,
                timestamp
            ));
            let _ = std::fs::create_dir_all(&test_dir);
            MidgeOptions {
                storage_mode: StorageMode::CloudBacked {
                    local_cache_path: test_dir,
                },
                memtable_size: 2 * 1024 * 1024,
                enable_compaction: false,
                transaction_memory_pool_bytes: None,
                cloud_write_policy: None,
                simulated_cloud_local_storage_budget_bytes: None,
                shutdown_cloud_drain_timeout: None,
            }
        }
        _ => panic!("unknown storage mode: {mode}"),
    }
}

pub fn for_each_storage_mode<F>(modes: &[&str], test_fn: F)
where
    F: Fn(&str, MidgeOptions),
{
    let only = std::env::var_os("MIDGE_TEST_ONLY_MODE");
    assert!(
        !modes.is_empty()
            && only.as_ref().is_none_or(|selected| {
                modes
                    .iter()
                    .any(|mode| selected.as_os_str() == std::ffi::OsStr::new(mode))
            }),
        "MIDGE_TEST_ONLY_MODE={only:?} selects no test case from {modes:?}"
    );
    for mode in modes {
        if let Some(only) = &only {
            if only.as_os_str() != std::ffi::OsStr::new(mode) {
                continue;
            }
        }

        if std::env::var_os("MIDGE_TEST_TRACE_MODES").is_some() {
            eprintln!("[midge-test] mode={mode}");
        }
        test_fn(mode, opts_for_mode(mode));
    }
}

pub fn test_temp_dir() -> tempfile::TempDir {
    tempfile::TempDir::new().expect("Failed to create temp dir")
}

pub fn open_with_mode(opts: &MidgeOptions, _mode: &str) -> Engine {
    Engine::open(opts.to_open_options()).expect("failed to open engine")
}

pub fn buffered_write_options(mode: &str) -> WriteOptions {
    if mode == "cloud" {
        WriteOptions::cloud_async()
    } else {
        WriteOptions::buffered()
    }
}

pub fn sync_write_options(mode: &str) -> WriteOptions {
    if mode == "cloud" {
        WriteOptions::cloud_strict()
    } else {
        WriteOptions::sync()
    }
}

pub mod test_helpers {
    use std::time::Duration;

    pub fn wait_for_signal_default<T>(rx: &std::sync::mpsc::Receiver<T>) -> Option<T> {
        rx.recv_timeout(Duration::from_secs(5)).ok()
    }
}

pub fn with_engine_restart<F1, F2>(opts: &MidgeOptions, before_restart: F1, after_restart: F2)
where
    F1: FnOnce(&Engine),
    F2: FnOnce(&Engine),
{
    {
        let mut engine = Engine::open(opts.to_open_options()).expect("open");
        before_restart(&engine);
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown before reopen");
    }

    {
        let engine = Engine::open(opts.to_open_options()).expect("reopen");
        after_restart(&engine);
    }
}

pub fn assert_get_equals(engine: &Engine, cf: &ColumnFamilyHandle, key: &[u8], expected: &[u8]) {
    let tx = engine
        .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin_tx failed");
    let result = tx.get(key).expect("get failed");
    assert_eq!(
        result.as_ref().map(std::convert::AsRef::as_ref),
        Some(expected)
    );
}

pub fn assert_key_absent(engine: &Engine, cf: &ColumnFamilyHandle, key: &[u8]) {
    let tx = engine
        .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin_tx failed");
    let result = tx.get(key).expect("get failed");
    assert!(
        result.is_none(),
        "Expected key to be absent, but found value"
    );
}

pub fn bulk_put(
    engine: &Engine,
    cf: &ColumnFamilyHandle,
    kvs: &[(&[u8], &[u8])],
) -> MidgeResult<()> {
    for (key, value) in kvs {
        let mut tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), value.to_vec(), None)?;
        tx.commit(WriteOptions::buffered())?;
    }
    Ok(())
}

/// Physical FORMAT 12 WAL files ordered by segment ID. A host simulator
/// stores the private selection in the cache beside its provider objects.
pub fn wal_segment_files(db_path: &std::path::Path) -> Vec<(u64, PathBuf)> {
    let cache = db_path.join("cache");
    let root = if !db_path.join("NAMESPACE").is_file() && cache.join("NAMESPACE").is_file() {
        cache.as_path()
    } else {
        db_path
    };
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => panic!("read WAL directory {}: {error}", db_path.display()),
    };
    let mut segments: Vec<(u64, PathBuf)> = entries
        .map(|entry| entry.expect("read WAL directory entry"))
        .filter(|entry| entry.file_type().expect("WAL file type").is_file())
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let id = name.strip_prefix("WAL-")?.parse().ok()?;
            (name == cntryl_midge_durability::selection::local::segment_path(id).0)
                .then(|| (id, entry.path()))
        })
        .collect();
    segments.sort();
    segments
}

/// Newest physical WAL in a fixture with no abandoned successor files.
pub fn open_wal_segment(db_path: &std::path::Path) -> PathBuf {
    wal_segment_files(db_path)
        .pop()
        .expect("a local database has an open WAL segment")
        .1
}

/// The WAL segment a new local database at `db_path` appends to first.
pub fn first_wal_segment(db_path: &std::path::Path) -> PathBuf {
    db_path.join(cntryl_midge_durability::selection::local::segment_path(1).0)
}

/// Sealed WAL segment files of the local database at `db_path`: every
/// segment but the newest, which is the open one.
pub fn sealed_wal_segment_files(db_path: &std::path::Path) -> Vec<PathBuf> {
    let mut segments = wal_segment_files(db_path);
    segments.pop();
    segments.into_iter().map(|(_, path)| path).collect()
}
