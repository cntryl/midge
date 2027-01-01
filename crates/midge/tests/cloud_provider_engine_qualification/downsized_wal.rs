use super::{crash, ensure_sqrzl_namespace, require_sqrzl, sqrzl_selected_root};
use cntryl_midge::__internal::simulation::SimulatedClock;
use cntryl_midge::__internal::startup::{StartupEvent, StartupObserver};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MemoryBudget, MidgeError, OpenOptions,
    SharedMemoryBudget, TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicU64, Ordering};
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
const CHECKPOINT: &str = "midge::recovery::after_checkpoint";
const TIMEOUT: Duration = Duration::from_secs(60);
const QUALIFICATION_PHASE: &str = "MIDGE_DOWNSIZED_WAL_QUALIFICATION_PHASE";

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
        let provider = CloudProviderConfig::sqrzl_s3(BUCKET);
        let written = sqrzl_selected_root(&provider, &prefix);
        assert_eq!(cached_table_count(&root.path().join("writer"), &prefix), 0);
        run_child(root.path(), &prefix, "interrupt", CHECKPOINT);
        let checkpointed = sqrzl_selected_root(&provider, &prefix);

        // Assert
        assert!(checkpointed.epoch > written.epoch);
        assert_ne!(checkpointed.manifest, written.manifest);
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
        fail::cfg_callback(CHECKPOINT, || {
            crash::abort_at_trigger("interrupt", CHECKPOINT)
        })
        .unwrap();
        let _engine = Engine::open(options(&root.join("interrupted"), &prefix, &mode)).unwrap();
        // Assert
        panic!("startup did not publish a recovery checkpoint");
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
    txn.commit(WriteOptions::strict()).unwrap();
    if mode == "independent" {
        let mut tail = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        let last = ROWS + 1;
        tail.put(last.to_be_bytes().to_vec(), value(last), None)
            .unwrap();
        tail.commit(WriteOptions::strict()).unwrap();
    }
    crash::abort_at_trigger(&mode, ACKNOWLEDGED);
}

#[test]
fn should_recover_acknowledged_sqrzl_wal_with_independent_memory_allowances() {
    // Arrange
    require_sqrzl("independent WAL recovery memory");
    ensure_sqrzl_namespace(&CloudProviderConfig::sqrzl_s3(BUCKET)).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let phase = std::env::var(QUALIFICATION_PHASE).ok();
    let (path, prefix) = if phase.is_some() {
        (
            std::path::PathBuf::from(std::env::var_os(ROOT).expect("qualification root")),
            std::env::var(PREFIX).expect("qualification prefix"),
        )
    } else {
        (
            temp.path().to_path_buf(),
            format!("engine/independent-replay/{}/", uuid::Uuid::new_v4()),
        )
    };
    assert!(matches!(phase.as_deref(), None | Some("seed" | "recover")));

    // Act
    if phase.as_deref() != Some("recover") {
        run_child(&path, &prefix, "independent", ACKNOWLEDGED);
    }
    if phase.as_deref() == Some("seed") {
        return;
    }
    let provider = CloudProviderConfig::sqrzl_s3(BUCKET);
    let predecessor = sqrzl_selected_root(&provider, &prefix);
    assert_eq!(cached_table_count(&path.join("writer"), &prefix), 0);

    let shared = SharedMemoryBudget::new(256 * MIB);
    let rejected_epoch = Arc::new(LeaseEpoch::default());
    let refused = Engine::open(independent_options(
        &path.join("refused"),
        &prefix,
        8,
        180,
        &shared,
        &rejected_epoch,
    ));

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(rejected_epoch.0.load(Ordering::Acquire), 0);
    assert_eq!(
        sqrzl_selected_root(&provider, &prefix),
        predecessor,
        "insufficient replay memory must leave the predecessor's selection intact"
    );
    assert_eq!(shared.used_bytes(), 0);
    let recovered_epoch = verify_independent_reopen(
        &path.join("recovered"),
        &prefix,
        270,
        &shared,
        predecessor.epoch,
    );
    verify_independent_reopen(
        &path.join("second-fresh"),
        &prefix,
        360,
        &shared,
        recovered_epoch,
    );
}

#[derive(Debug, Default)]
struct LeaseEpoch(AtomicU64);

impl StartupObserver for LeaseEpoch {
    fn observe(&self, event: StartupEvent) {
        if let StartupEvent::LeaseAcquired { epoch } = event {
            self.0.store(epoch, Ordering::Release);
        }
    }
}

fn independent_options(
    path: &Path,
    prefix: &str,
    replay_mib: usize,
    clock_offset_seconds: u64,
    shared: &SharedMemoryBudget,
    epoch: &Arc<LeaseEpoch>,
) -> OpenOptions {
    let clock = SimulatedClock::new();
    clock.advance(Duration::from_secs(clock_offset_seconds));
    OpenOptions::cloud(
        path,
        CloudStorageLocation::new(CloudProviderConfig::sqrzl_s3(BUCKET), prefix),
    )
    .lease_ttl(TIMEOUT)
    .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
    .lease_clock_for_testing(Arc::new(clock))
    .startup_observer_for_testing(epoch.clone())
    .memory_budget(MemoryBudget::Bytes(64 * MIB))
    .cloud_wal_recovery_memory_budget(replay_mib * MIB)
    .shared_memory_budget(shared.clone())
    .local_storage_budget(256 * MIB as u64)
    .background_compaction_for_testing(false)
    .build()
    .unwrap()
}

fn verify_independent_reopen(
    path: &Path,
    prefix: &str,
    clock_offset_seconds: u64,
    shared: &SharedMemoryBudget,
    prior_epoch: u64,
) -> u64 {
    let epoch = Arc::new(LeaseEpoch::default());
    let mut engine = Engine::open(independent_options(
        path,
        prefix,
        192,
        clock_offset_seconds,
        shared,
        &epoch,
    ))
    .unwrap();
    let current_epoch = epoch.0.load(Ordering::Acquire);
    assert!(current_epoch > prior_epoch);
    let startup = engine.metrics().get_runtime_metrics().unwrap();
    assert_eq!(
        startup.total_memtable_bytes, 0,
        "the replayed tail must be checkpointed before admission"
    );
    assert!(startup.manifest_flush_frontiers.get(&0).unwrap().unwrap() > ROWS);

    let txn = engine.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    for row in 1..=ROWS + 1 {
        assert_eq!(
            txn.get(&row.to_be_bytes()).unwrap().unwrap().as_ref(),
            value(row)
        );
    }
    drop(txn);
    let metrics = engine.metrics();
    let replay = metrics.cloud_wal_recovery_memory().unwrap();
    let runtime = metrics
        .get_runtime_metrics()
        .unwrap()
        .memory_budget
        .unwrap();
    assert_eq!(replay.allowance_bytes, 192 * MIB);
    assert!(replay.peak_accounted_bytes <= replay.allowance_bytes);
    assert_eq!(runtime.limit_bytes, 64 * MIB);
    assert!(runtime.peak_bytes <= runtime.limit_bytes && runtime.peak_bytes > 0);
    eprintln!("fenced epoch {current_epoch}, replay {replay:?}, steady state {runtime:?}");
    drop(metrics);
    engine.shutdown(TIMEOUT).unwrap();
    drop(engine);
    assert_eq!(shared.used_bytes(), 0);
    current_epoch
}

fn options(path: &Path, prefix: &str, mode: &str) -> OpenOptions {
    let clock = SimulatedClock::new();
    let opts = OpenOptions::cloud(
        path,
        CloudStorageLocation::new(CloudProviderConfig::sqrzl_s3(BUCKET), prefix),
    )
    .lease_ttl(Duration::from_secs(60))
    .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .local_storage_budget(256 * MIB as u64)
    .background_compaction_for_testing(false);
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
            .memtable_flush_threshold_for_testing(128 * MIB)
            .transaction_memory_pool_size_for_testing(if mode == "split" {
                8 * MIB
            } else {
                128 * MIB
            })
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
    let layout = engine.metrics().get_storage_layout().unwrap();
    let tables: usize = layout.levels.iter().map(|level| level.file_count).sum();
    assert!(tables > 1);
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

/// Count the tables named by the catalog in one private cache.
fn cached_table_count(cache: &Path, prefix: &str) -> usize {
    use cntryl_midge_durability::selection::{local, Catalog};

    let database = sqrzl_selected_root(&CloudProviderConfig::sqrzl_s3(BUCKET), prefix).database;
    let fs = cntryl_midge_core::io::RealFs::open_existing(cache).unwrap();
    let root = local::read(&fs, database).expect("private cache selection");
    Catalog::read(&fs, &root)
        .expect("private cache catalog")
        .tables()
        .count()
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
