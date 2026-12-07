use super::{crash, ensure_sqrzl_namespace, require_sqrzl};
use cntryl_midge::__internal::{recovery::ManifestPersistence, simulation::SimulatedClock};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MemoryBudget, OpenOptions, TransactionMode,
    WriteOptions,
};
use std::{path::Path, process::Command, sync::Arc, time::Duration};

const MIB: usize = 1024 * 1024;
const ROWS: u64 = 136;
const VALUE_BYTES: usize = MIB / 4;
const BUCKET: &str = "midge-sqrzl-downsized-wal";
const CHILD: &str = "downsized_wal::should_abort_at_native_wal_recovery_boundary_in_child";
const ROOT: &str = "MIDGE_DOWNSIZED_WAL_ROOT";
const PREFIX: &str = "MIDGE_DOWNSIZED_WAL_PREFIX";
const MODE: &str = "MIDGE_DOWNSIZED_WAL_MODE";
const ACKNOWLEDGED: &str = "downsized-wal::after-cluster-acknowledgement";
const STAGED_PART: &str = "midge::recovery::after_staging_checkpoint_part";
const TIMEOUT: Duration = Duration::from_secs(60);

#[test]
fn should_recover_large_acknowledged_wal_when_a_sqrzl_checkpoint_is_interrupted() {
    // Arrange
    require_sqrzl("downsized WAL recovery");
    ensure_sqrzl_namespace(&CloudProviderConfig::sqrzl_s3(BUCKET)).unwrap();

    // Act: both storage formats have distinct retained WAL units.
    for mode in ["resident", "split"] {
        let root = tempfile::tempdir().unwrap();
        let prefix = format!("engine/downsized-wal/{mode}/{}/", uuid::Uuid::new_v4());
        run_child(root.path(), &prefix, mode, ACKNOWLEDGED);
        let writer = ManifestPersistence::load(&root.path().join("writer")).unwrap();
        assert!(writer.files.is_empty());
        run_child(root.path(), &prefix, "interrupt", STAGED_PART);
        let staged = ManifestPersistence::load(&root.path().join("interrupted")).unwrap();

        // Assert
        assert!(staged.files.is_empty());
        assert_eq!(staged.flush_frontiers(), writer.flush_frontiers());
        check_recovered(&root.path().join("recovered"), &prefix);
        check_recovered(&root.path().join("second-fresh"), &prefix);
    }
}

#[test]
fn should_abort_at_native_wal_recovery_boundary_in_child() {
    // Arrange
    let Some(root) = std::env::var_os(ROOT) else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let prefix = std::env::var(PREFIX).unwrap();
    let mode = std::env::var(MODE).unwrap();
    let _guard = fail::FailScenario::setup();

    // Act at the requested durable boundary.
    if mode == "interrupt" {
        fail::cfg_callback(STAGED_PART, || {
            crash::abort_at_trigger("interrupt", STAGED_PART)
        })
        .unwrap();
        let _engine = Engine::open(options(&root.join("interrupted"), &prefix, &mode)).unwrap();
        // Assert
        panic!("startup did not stage a bounded checkpoint part");
    }
    // Hold concurrent flush work before it can create an SST. The real WAL
    // upload must acknowledge the transaction before the child exits.
    fail::cfg_callback("midge::flush_worker::before_build", || {
        std::thread::park_timeout(TIMEOUT);
    })
    .unwrap();
    let engine = Engine::open(options(&root.join("writer"), &prefix, &mode)).unwrap();
    let mut txn = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    for row in 1..=ROWS {
        txn.put(row.to_be_bytes().to_vec(), value(row), None)
            .unwrap();
    }
    assert_eq!(
        root.join("writer/txn")
            .read_dir()
            .is_ok_and(|mut entries| entries.next().is_some()),
        mode == "split",
    );
    txn.commit(WriteOptions::cloud_strict()).unwrap();
    crash::abort_at_trigger(&mode, ACKNOWLEDGED);
}

fn options(path: &Path, prefix: &str, mode: &str) -> OpenOptions {
    let clock = SimulatedClock::new();
    let opts = OpenOptions::cloud(
        path,
        CloudStorageLocation::new(CloudProviderConfig::sqrzl_s3(BUCKET), prefix),
    )
    .lease_ttl(Duration::from_secs(60))
    .lease_clock_skew_tolerance(Duration::ZERO)
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .local_storage_budget(256 * MIB as u64)
    .background_compaction(false);
    match mode {
        "interrupt" | "recover" => {
            let offset = if mode == "interrupt" { 90 } else { 180 };
            clock.advance(Duration::from_secs(offset));
            opts.memory_budget(MemoryBudget::Bytes(256 * MIB)).build()
        }
        _ => opts
            .memory_budget(MemoryBudget::Bytes(16 * 1024 * MIB))
            .local_storage_budget(512 * MIB as u64)
            .with_memtable_size_limit(256 * MIB)
            .with_memtable_flush_threshold(128 * MIB)
            .transaction_memory_pool_size(if mode == "split" { 8 * MIB } else { 128 * MIB })
            .build(),
    }
    .unwrap()
}

fn run_child(path: &Path, prefix: &str, mode: &str, trigger: &str) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", CHILD, "--nocapture"])
        .env(ROOT, path)
        .env(PREFIX, prefix)
        .env(MODE, mode);
    crash::run_child_expect_abort(&mut command, mode, trigger, path);
}

fn check_recovered(path: &Path, prefix: &str) {
    let mut engine = Engine::open(options(path, prefix, "recover")).unwrap();
    let state = ManifestPersistence::load(path).unwrap();
    assert!(state.files.len() > 1);
    let txn = engine.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    for row in 1..=ROWS {
        assert_eq!(
            txn.get(&row.to_be_bytes()).unwrap().unwrap().as_ref(),
            value(row)
        );
    }
    drop(txn);
    engine.shutdown(TIMEOUT).unwrap();
}

fn value(row: u64) -> Vec<u8> {
    let mut random = row;
    (0..VALUE_BYTES / 8)
        .flat_map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()
        })
        .collect()
}
