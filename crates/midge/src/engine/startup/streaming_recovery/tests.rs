use crate::{Engine, OpenOptions, TransactionMode};
use std::time::Duration;

mod selected;
use selected::{installed, publish_large, publish_wal};

#[cfg(feature = "internal-testing")]
mod checkpoint_accounting;

#[cfg(all(feature = "failpoints", feature = "internal-testing"))]
mod deadline_checkpoint;

const MIB: usize = 1024 * 1024;
const DOWNSIZE_ROWS: u64 = 136;
const DOWNSIZE_VALUE_BYTES: usize = 256 * 1024;

#[test]
fn should_recover_large_resident_batch_twice_in_fresh_small_caches() -> crate::MidgeResult<()> {
    recover_acknowledged_large_transaction(false)
}

#[test]
fn should_recover_large_split_transaction_twice_in_fresh_small_caches() -> crate::MidgeResult<()> {
    recover_acknowledged_large_transaction(true)
}

#[test]
fn should_keep_cloud_wal_authority_when_recovery_scratch_is_full() -> crate::MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let timeout = Duration::from_secs(30);
    let small = downsizing_options(path, 256 * MIB, 24 * MIB as u64)?;
    let segment = publish_large(path, true)?;
    assert!(segment.len() > 24 * MIB);
    let before =
        selected::store(path).read(&cntryl_midge_core::common::OperationDeadline::unbounded())?;

    // Act
    let result = Engine::open(small);

    // Assert
    assert!(
        matches!(result, Err(crate::MidgeError::NoSpace(_))),
        "{:?}",
        result.err()
    );
    let after =
        selected::store(path).read(&cntryl_midge_core::common::OperationDeadline::unbounded())?;
    assert_eq!(after.manifest, before.manifest);
    segment.assert_unchanged(path);
    check_downsized_reopen(
        path,
        downsizing_options(path, 256 * MIB, 160 * MIB as u64)?,
        timeout,
    )
}

fn downsizing_options(
    path: &std::path::Path,
    memory: usize,
    disk: u64,
) -> crate::MidgeResult<OpenOptions> {
    OpenOptions::cloud_simulated(path.join("db"), "bucket", "downsizing")
        .memory_budget(crate::MemoryBudget::Bytes(memory))
        .local_storage_budget(disk)
        .background_compaction_for_testing(false)
        .build()
}

fn recover_acknowledged_large_transaction(split: bool) -> crate::MidgeResult<()> {
    // Arrange
    let seed = tempfile::tempdir()?;
    let cache = tempfile::tempdir()?;
    let next_cache = tempfile::tempdir()?;
    let opts = |path, memory| downsizing_options(path, memory, 160 * MIB as u64);
    let timeout = Duration::from_secs(30);
    let segment = publish_large(seed.path(), split)?;
    assert!(segment.len() > 32 * MIB);
    drop(segment);
    std::fs::create_dir(cache.path().join("db"))?;
    std::fs::create_dir(next_cache.path().join("db"))?;
    std::fs::rename(
        seed.path().join("db/cloud_store"),
        cache.path().join("db/cloud_store"),
    )?;

    // Act and assert: each open installs every acknowledged value, and the
    // committed frontier covers the oversized unit only with all its SSTs.
    check_downsized_reopen(cache.path(), opts(cache.path(), 256 * MIB)?, timeout)?;
    std::fs::rename(
        cache.path().join("db/cloud_store"),
        next_cache.path().join("db/cloud_store"),
    )?;
    check_downsized_reopen(
        next_cache.path(),
        opts(next_cache.path(), 256 * MIB)?,
        timeout,
    )
}

fn check_downsized_reopen(
    path: &std::path::Path,
    options: OpenOptions,
    timeout: Duration,
) -> crate::MidgeResult<()> {
    let mut engine = Engine::open(options)?;
    assert!(
        installed(&engine).len() > 1,
        "oversized unit must span bounded SSTs"
    );
    let metrics = engine.metrics().get_runtime_metrics()?;
    assert_eq!(
        metrics.manifest_flush_frontiers.get(&0).unwrap().unwrap(),
        DOWNSIZE_ROWS + 2
    );
    let mut uncovered = 0;
    selected::store(path).replay(
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
        |_, _| {
            uncovered += 1;
            Ok(())
        },
    )?;
    assert_eq!(uncovered, 0);
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    for row in 2..=DOWNSIZE_ROWS + 1 {
        assert_eq!(
            read.get(&row.to_be_bytes())?.as_deref(),
            Some(large_recovery_value(row, DOWNSIZE_VALUE_BYTES).as_slice()),
        );
    }
    drop(read);
    engine.shutdown(timeout)
}

fn large_recovery_value(sequence: u64, len: usize) -> Vec<u8> {
    let mut random = sequence;
    (0..len.div_ceil(8))
        .flat_map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()
        })
        .take(len)
        .collect()
}

fn value(sequence: u64) -> Vec<u8> {
    let mut random = sequence.wrapping_mul(0x9e37_79b9);
    (0..2048)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            random.to_le_bytes()[0]
        })
        .collect()
}

fn options(path: &std::path::Path, budget: u64) -> OpenOptions {
    OpenOptions::cloud_simulated(path.join("db"), "bucket", "streaming-recovery")
        .local_storage_budget(budget)
        .with_memtable_size_limit(64 * 1024)
        .background_compaction_for_testing(false)
        .build()
        .expect("options")
}

#[test]
fn should_recover_single_cloud_wal_larger_than_configured_local_disk() {
    for budget in [256 * 1024_u64, 512 * 1024] {
        // Arrange
        let dir = tempfile::tempdir().expect("database directory");
        let opts = options(dir.path(), budget);
        let records = budget * 3 / 2048;
        let source = publish_wal(dir.path(), records);
        assert!(source.len() as u64 > budget);

        // Act
        let mut recovered = Engine::open(opts).expect("stream WAL through bounded checkpoints");
        let cf = recovered
            .get_column_family("default")
            .expect("default column family");
        {
            let tx = recovered
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("read transaction");
            for sequence in 1..=records {
                assert_eq!(
                    tx.get(&sequence.to_be_bytes())
                        .expect("recovered read")
                        .as_deref(),
                    Some(value(sequence).as_slice())
                );
            }
        }

        // Assert
        source.assert_retired(dir.path(), records * 3);
        assert!(installed(&recovered).len() > 1);
        assert!(!dir.path().join("db/cache/wal").exists());
        recovered
            .shutdown(std::time::Duration::from_secs(30))
            .expect("shutdown recovered engine");
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_exit_after_durable_recovery_checkpoint_in_child() {
    // Arrange
    let Some(path) = std::env::var_os("MIDGE_RECOVERY_CHECKPOINT_CHILD") else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let budget = std::env::var("MIDGE_RECOVERY_CHECKPOINT_BUDGET")
        .ok()
        .map_or(256 * 1024, |value| value.parse::<u64>().expect("budget"));
    let observe_only = std::env::var_os("MIDGE_RECOVERY_CHECKPOINT_OBSERVE_ONLY").is_some();
    let peak = observe_publication_disk(&path, budget);
    let marker = path.join("checkpoint-crash-observed");
    let peak_marker = path.join("checkpoint-working-peak");
    let checkpoint_path = path.clone();
    let checkpoint_peak = peak.clone();
    let crash_point = std::env::var("MIDGE_RECOVERY_CRASH_POINT")
        .unwrap_or_else(|_| "midge::recovery::after_checkpoint".into());
    fail::cfg_callback(&crash_point, move || {
        record_working_peak(&checkpoint_path, budget, &checkpoint_peak);
        if !observe_only {
            std::fs::write(
                &peak_marker,
                checkpoint_peak
                    .load(std::sync::atomic::Ordering::SeqCst)
                    .to_string(),
            )
            .expect("peak marker");
            std::fs::write(&marker, b"after durable checkpoint").expect("crash marker");
            std::process::exit(73);
        }
    })
    .expect("configure child checkpoint observation");

    // Act
    let mut engine = Engine::open(options(&path, budget)).expect("recover in child");

    // Assert
    assert!(observe_only, "child did not reach checkpoint");
    engine
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown observed recovery");
    std::fs::write(
        path.join("checkpoint-working-peak"),
        peak.load(std::sync::atomic::Ordering::SeqCst).to_string(),
    )
    .expect("peak marker");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_entire_wal_after_process_exits_between_checkpoints() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let records = 384;
    let source = publish_wal(dir.path(), records);
    // Act
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_durable_recovery_checkpoint_in_child", "--nocapture"])
        .env("MIDGE_RECOVERY_CHECKPOINT_CHILD", dir.path())
        .output().expect("run checkpoint child");
    assert_eq!(
        output.status.code(),
        Some(73),
        "child stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read(dir.path().join("checkpoint-crash-observed")).expect("exact crash marker"),
        b"after durable checkpoint"
    );
    source.assert_unchanged(dir.path());
    let opts = restart_options(dir.path(), 256 * 1024);
    let mut recovered = Engine::open(opts).expect("restart incremental replay");

    // Assert
    let cf = recovered
        .get_column_family("default")
        .expect("column family");
    {
        let tx = recovered
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        for sequence in 1..=records {
            assert_eq!(
                tx.get(&sequence.to_be_bytes())
                    .expect("recovered read")
                    .as_deref(),
                Some(value(sequence).as_slice())
            );
        }
    }
    recovered
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown");
}

#[cfg(feature = "failpoints")]
fn restart_clock(path: &std::path::Path, budget: u64) -> std::sync::Arc<dyn crate::Clock> {
    let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
    let prior = options(path, budget);
    clock.advance(prior.lease_ttl() + prior.lease_clock_skew_tolerance() + Duration::from_secs(1));
    std::sync::Arc::new(clock)
}

#[cfg(feature = "failpoints")]
fn restart_options(path: &std::path::Path, budget: u64) -> OpenOptions {
    OpenOptions::cloud_simulated(path.join("db"), "bucket", "streaming-recovery")
        .local_storage_budget(budget)
        .with_memtable_size_limit(64 * 1024)
        .background_compaction_for_testing(false)
        .lease_clock_for_testing(restart_clock(path, budget))
        .build()
        .unwrap()
}

#[cfg(feature = "failpoints")]
fn local_working_bytes(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .expect("working directory")
        .map(|entry| {
            let entry = entry.expect("working entry");
            if entry.file_name() == "cloud_store" {
                return 0;
            }
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                // The engine deleted it after the listing, so it uses no disk.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
                Err(error) => panic!("working metadata: {error}"),
            };
            if metadata.is_dir() {
                local_working_bytes(&entry.path())
            } else {
                metadata.len()
            }
        })
        .sum()
}

#[cfg(feature = "failpoints")]
fn record_working_peak(path: &std::path::Path, budget: u64, peak: &std::sync::atomic::AtomicU64) {
    let working = local_working_bytes(path);
    peak.fetch_max(working, std::sync::atomic::Ordering::SeqCst);
    assert!(
        working <= budget,
        "working bytes {working} exceed configured disk {budget}"
    );
}

#[cfg(feature = "failpoints")]
fn observe_publication_disk(
    path: &std::path::Path,
    budget: u64,
) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
    let peak = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    for name in [
        "midge::flush_worker::before_publication",
        "midge::flush_worker::after_sst_finalization",
        "midge::flush_worker::after_cloud_sst_upload",
        "midge::flush_worker::before_manifest_persist",
        "midge::flush_worker::after_control_metadata_publication",
    ] {
        let path = path.to_path_buf();
        let peak = peak.clone();
        fail::cfg_callback(name, move || record_working_peak(&path, budget, &peak))
            .expect("publication disk observation");
    }
    peak
}

#[cfg(feature = "failpoints")]
fn checkpoint_child(
    path: &std::path::Path,
    budget: u64,
    observe_only: bool,
) -> std::process::Output {
    let mut command = std::process::Command::new(std::env::current_exe().expect("test binary"));
    command.args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_durable_recovery_checkpoint_in_child", "--nocapture"])
        .env("MIDGE_RECOVERY_CHECKPOINT_CHILD", path)
        .env("MIDGE_RECOVERY_CHECKPOINT_BUDGET", budget.to_string());
    if observe_only {
        command.env("MIDGE_RECOVERY_CHECKPOINT_OBSERVE_ONLY", "1");
    }
    command.output().expect("run checkpoint child")
}

#[cfg(feature = "failpoints")]
fn assert_child_output(output: &std::process::Output, expected: i32) {
    assert_eq!(
        output.status.code(),
        Some(expected),
        "child stdout: {}\nchild stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "failpoints")]
fn assert_observed_peak(path: &std::path::Path, budget: u64) {
    let peak = std::fs::read_to_string(path.join("checkpoint-working-peak"))
        .expect("measured publication peak")
        .parse::<u64>()
        .expect("peak bytes");
    assert!(
        peak > 0 && peak <= budget,
        "observed peak {peak}, configured disk {budget}"
    );
}

#[cfg(feature = "failpoints")]
#[test]
fn should_bound_working_disk_at_publication_boundaries_when_recovering_large_wal() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let budget = 256 * 1024;
    let source = publish_wal(dir.path(), 384);
    assert!(source.len() as u64 > 3 * budget);

    // Act
    let output = checkpoint_child(dir.path(), budget, true);

    // Assert
    assert_child_output(&output, 0);
    assert_observed_peak(dir.path(), budget);
    source.assert_retired(dir.path(), 384 * 3);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_every_family_after_only_first_family_checkpoint_is_published() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let budget = 256 * 1024;
    let second_id = 1;
    let source = selected::publish_rows(dir.path(), 384, Some(second_id)).unwrap();

    // Act
    let output = checkpoint_child(dir.path(), budget, false);

    // Assert
    assert_child_output(&output, 73);
    assert_observed_peak(dir.path(), budget);
    let uncovered = selected::uncovered(dir.path());
    assert_eq!(uncovered.first(), Some(&second_id));
    assert_eq!(uncovered.len(), 381);
    source.assert_unchanged(dir.path());
    let opts = restart_options(dir.path(), budget);
    let mut recovered = Engine::open(opts).expect("recover unfinished family");
    for (family, sequence) in [(0, 1), (second_id, 3)] {
        let tx = recovered
            .begin_tx(family, TransactionMode::ReadOnly)
            .expect("read transaction");
        assert_eq!(
            tx.get(b"atomic").expect("atomic value").as_deref(),
            Some(value(sequence).as_slice())
        );
    }
    {
        let tx = recovered
            .begin_tx(0, TransactionMode::ReadOnly)
            .expect("read tail");
        for sequence in 5_u64..=384 {
            assert_eq!(
                tx.get(&sequence.to_be_bytes())
                    .expect("tail value")
                    .as_deref(),
                Some(value(sequence).as_slice())
            );
        }
    }
    recovered
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown");
}

#[cfg(feature = "failpoints")]
fn spilled_options(path: &std::path::Path) -> crate::OpenOptionsBuilder {
    OpenOptions::cloud_simulated(path.join("db"), "bucket", "streaming-recovery")
        .local_storage_budget(4 * 1024 * 1024)
        .transaction_memory_pool_size_for_testing(8 * 1024)
        .with_memtable_size_limit(8 * 1024)
        .background_compaction_for_testing(false)
}

#[cfg(feature = "failpoints")]
fn spilled_value() -> Vec<u8> {
    value(99).repeat(32)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_exit_after_cloud_durable_spilled_transaction_in_child() {
    // Arrange
    let Some(path) = std::env::var_os("MIDGE_RECOVERY_SPILL_CHILD") else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let engine = Engine::open(spilled_options(&path).build().unwrap()).expect("open spill writer");
    fail::cfg("midge::flush_worker::before_build", "pause").expect("pause SST publication");
    let mut tx = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("spilled transaction");

    // Act
    tx.put(b"spilled".to_vec(), spilled_value(), None)
        .expect("spill value larger than transaction pool");
    tx.commit(crate::WriteOptions::strict())
        .expect("accept cloud durable spilled transaction");

    // Assert
    std::fs::write(path.join("spill-commit-observed"), b"cloud durable").expect("commit marker");
    std::process::exit(74);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_accepted_spilled_transaction_above_configured_spill_threshold() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    // Act
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_cloud_durable_spilled_transaction_in_child", "--nocapture"])
        .env("MIDGE_RECOVERY_SPILL_CHILD", dir.path()).output().expect("run spill child");
    assert_child_output(&output, 74);
    assert!(dir.path().join("spill-commit-observed").exists());
    assert_eq!(
        selected::uncovered(dir.path()),
        vec![0],
        "spilled transaction must be recovered from the WAL"
    );
    assert_eq!(selected::uploaded(dir.path()).len(), 0);
    let opts = spilled_options(dir.path())
        .lease_clock_for_testing(restart_clock(dir.path(), 4 * 1024 * 1024))
        .build()
        .unwrap();
    let mut recovered =
        Engine::open(opts).expect("recover transaction above spill and freeze thresholds");

    // Assert
    {
        let tx = recovered
            .begin_tx(0, TransactionMode::ReadOnly)
            .expect("read transaction");
        assert_eq!(
            tx.get(b"spilled").expect("recovered value").as_deref(),
            Some(spilled_value().as_slice())
        );
    }
    recovered
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown recovered writer");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_abandon_orphan_names_when_checkpoint_publication_is_interrupted() {
    for crash_point in [
        "midge::recovery::before_name_reservation",
        "midge::recovery::after_name_reservation",
        "midge::flush_worker::after_sst_finalization",
        "midge::flush_worker::after_cloud_sst_upload",
        "midge::flush_worker::before_manifest_persist",
        "midge::flush_worker::after_control_metadata_publication",
        "midge::recovery::after_checkpoint",
    ] {
        // Arrange
        let dir = tempfile::tempdir().expect("crash directory");
        let budget = 512 * 1024;
        let source = publish_wal(dir.path(), 384);

        // Act
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_durable_recovery_checkpoint_in_child", "--nocapture"])
            .env("MIDGE_RECOVERY_CHECKPOINT_CHILD", dir.path())
            .env("MIDGE_RECOVERY_CHECKPOINT_BUDGET", budget.to_string())
            .env("MIDGE_RECOVERY_CRASH_POINT", crash_point)
            .output().expect("crash child");
        assert_child_output(&output, 73);
        source.assert_unchanged(dir.path());
        let uploaded = selected::uploaded(dir.path());
        let unpublished = matches!(
            crash_point,
            "midge::flush_worker::after_cloud_sst_upload"
                | "midge::flush_worker::before_manifest_persist"
        );
        if unpublished {
            assert_eq!(
                uploaded.len(),
                1,
                "expected a real orphan after {crash_point}"
            );
        }
        let mut recovered =
            Engine::open(restart_options(dir.path(), budget)).expect("resume interrupted recovery");

        // Assert
        for name in uploaded {
            assert_eq!(
                installed(&recovered).contains(&name),
                !unpublished,
                "{crash_point}: {name}"
            );
        }
        {
            let tx = recovered
                .begin_tx(0, TransactionMode::ReadOnly)
                .expect("verify transaction");
            for sequence in 1_u64..=384 {
                assert_eq!(
                    tx.get(&sequence.to_be_bytes())
                        .expect("recovered value")
                        .as_deref(),
                    Some(value(sequence).as_slice()),
                    "{crash_point}: {sequence}"
                );
            }
        }
        recovered
            .shutdown(std::time::Duration::from_secs(30))
            .expect("shutdown recovered engine");
    }
}

#[test]
fn should_flush_admitted_large_value_when_memtable_target_is_small() {
    // Arrange
    // This qualifies flush and recovery, so leave room for shared-runner I/O
    // and the cloud shutdown drain instead of testing caller deadlines.
    const SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_mins(2);
    let directory = tempfile::tempdir().expect("large-value database");
    let opts = OpenOptions::cloud_simulated(directory.path(), "bucket", "large-flush")
        .memory_budget(crate::MemoryBudget::Bytes(32 * 1024 * 1024))
        .local_storage_budget(16 * 1024 * 1024)
        .with_memtable_size_limit(8 * 1024)
        .storage_io_timeout_for_testing(std::time::Duration::from_secs(10))
        .runtime_response_timeout_for_testing(std::time::Duration::from_mins(1))
        .background_compaction_for_testing(false)
        .build()
        .expect("small target with larger engine resources");
    let mut engine = Engine::open(opts.clone()).expect("open");
    let payload: Vec<_> = (0..256).flat_map(value).collect();
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("write");
    tx.put(b"large".to_vec(), payload.clone(), None)
        .expect("large put");
    tx.commit(crate::WriteOptions::strict())
        .expect("cloud acknowledgment");

    // Act
    let result = engine.flush_cf(&cf);
    let shutdown = engine.shutdown(SHUTDOWN_TIMEOUT);
    drop(engine);

    // Assert
    result.expect("flush target is not a maximum legal record size");
    shutdown.expect("shutdown");
    let mut recovered = Engine::open(opts).expect("reopen");
    let tx = recovered
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("verify");
    assert_eq!(
        tx.get(b"large").expect("large value").as_deref(),
        Some(payload.as_slice())
    );
    drop(tx);
    recovered
        .shutdown(SHUTDOWN_TIMEOUT)
        .expect("close verifier");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_exit_after_runtime_flush_uploads_sst_in_child() {
    // Arrange
    let Some(path) = std::env::var_os("MIDGE_FLUSH_UPLOAD_CRASH_CHILD") else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let engine = Engine::open(options(&path, 4 * 1024 * 1024)).expect("open flush writer");
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("write");
    tx.put(b"before-crash".to_vec(), value(1), None)
        .expect("put");
    tx.commit(crate::WriteOptions::strict())
        .expect("cloud acknowledgment");
    fail::cfg_callback("midge::flush_worker::after_cloud_sst_upload", || {
        std::process::exit(75);
    })
    .expect("crash after SST upload");

    // Act
    let _ = engine.flush_cf(&cf);

    // Assert
    panic!("flush must reach the post-upload crash point");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_not_reuse_flush_sst_name_when_crash_follows_remote_upload() {
    // Arrange
    let dir = tempfile::tempdir().expect("crash directory");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "engine::startup::streaming_recovery::tests::should_exit_after_runtime_flush_uploads_sst_in_child",
            "--nocapture",
        ])
        .env("MIDGE_FLUSH_UPLOAD_CRASH_CHILD", dir.path())
        .output()
        .expect("crash child");
    assert_child_output(&output, 75);
    assert_eq!(selected::uncovered(dir.path()), vec![0]);
    let orphans = selected::uploaded(dir.path());
    assert_eq!(
        orphans.len(),
        1,
        "the child must leave an uploaded, unpublished SST"
    );

    // Act
    let mut engine = Engine::open(restart_options(dir.path(), 4 * 1024 * 1024))
        .expect("reopen after crash between upload and publication");
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("write");
    tx.put(b"after-crash".to_vec(), value(2), None)
        .expect("put");
    tx.commit(crate::WriteOptions::strict())
        .expect("cloud acknowledgment");
    engine
        .flush_cf(&cf)
        .expect("flush must not collide with the orphaned SST name");

    // Assert
    let live = installed(&engine);
    for orphan in &orphans {
        assert!(!live.contains(orphan), "orphaned SST name reused: {orphan}");
    }
    {
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read");
        assert_eq!(
            tx.get(b"before-crash").expect("read").as_deref(),
            Some(value(1).as_slice())
        );
        assert_eq!(
            tx.get(b"after-crash").expect("read").as_deref(),
            Some(value(2).as_slice())
        );
    }
    engine
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown");
}

fn replay_bounded_options(path: &std::path::Path) -> OpenOptions {
    // 16 MiB budget: the transaction pool is ~1.6 MiB and cloud replay
    // accepts at most 1 MiB per transaction.
    replay_bounded_builder(OpenOptions::cloud_simulated(
        path,
        "bucket",
        "replay-bounded",
    ))
    .build()
    .expect("replay-bounded options")
}

fn replay_bounded_builder(builder: crate::OpenOptionsBuilder) -> crate::OpenOptionsBuilder {
    builder
        .memory_budget(crate::MemoryBudget::Bytes(16 * 1024 * 1024))
        .local_storage_budget(64 * 1024 * 1024)
        .background_compaction_for_testing(false)
}

fn incompressible(len: usize) -> Vec<u8> {
    value(7).into_iter().cycle().take(len).collect()
}

fn commit_one(engine: &Engine, key: &[u8], value: Vec<u8>) -> crate::MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value, None)?;
    tx.commit(crate::WriteOptions::strict())?;
    Ok(())
}

#[test]
fn should_replay_only_admitted_writes_when_cloud_topologies_share_the_same_limit(
) -> crate::MidgeResult<()> {
    use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};

    for provider in [false, true] {
        for spilled in [false, true] {
            // Arrange
            let dir = tempfile::tempdir()?;
            let builder = if provider {
                let store = SimulatedObjectStore::versioned(Schedule::Eager);
                OpenOptions::cloud(
                    dir.path(),
                    crate::CloudStorageLocation::new(
                        crate::CloudProviderConfig::aws_s3_static(
                            "bucket",
                            "us-east-1",
                            "access",
                            "secret",
                        ),
                        "replay-bounded/",
                    ),
                )
                .object_store_for_testing(std::sync::Arc::new(store.process()))
            } else {
                OpenOptions::cloud_simulated(dir.path(), "bucket", "replay-bounded")
            };
            let mut builder = replay_bounded_builder(builder);
            if spilled {
                builder = builder.transaction_memory_pool_size_for_testing(8 * 1024);
            }
            let options = builder.build()?;
            let limit = super::StartupWalReplay::writer_max_txn_bytes(&options);
            let accepted = incompressible(limit / 2 - 4096);
            let mut engine = Engine::open(options.clone())?;

            // Act
            commit_one(&engine, b"accepted", accepted.clone())?;
            let before = engine.metrics().get_runtime_metrics()?;
            let refused = commit_one(&engine, b"refused", incompressible(limit + 1));
            let after = engine.metrics().get_runtime_metrics()?;
            engine.shutdown(Duration::from_secs(30))?;
            let reopened = Engine::open(options)?;
            let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;

            // Assert
            assert!(
                matches!(refused, Err(crate::MidgeError::ResourceLimit(_))),
                "{refused:?}"
            );
            assert_eq!(after.current_sequence, before.current_sequence);
            assert_eq!(after.wal_append_count, before.wal_append_count);
            assert_eq!(
                reader.get(b"accepted")?.as_deref(),
                Some(accepted.as_slice())
            );
            assert!(reader.get(b"refused")?.is_none());
        }
    }
    Ok(())
}

#[test]
fn should_reject_cloud_commit_that_recovery_could_not_replay() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let mut engine = Engine::open(replay_bounded_options(dir.path())).expect("open writer");
    let limit = super::StartupWalReplay::writer_max_txn_bytes(&replay_bounded_options(dir.path()));

    // Act
    let resident = commit_one(&engine, b"resident", incompressible(limit + 1));
    let spilled = commit_one(&engine, b"spilled", incompressible(3 * limit));
    commit_one(&engine, b"small", incompressible(1024)).expect("small commit still works");
    engine
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown writer");
    let reopened = Engine::open(replay_bounded_options(dir.path()))
        .expect("every accepted transaction must be replayable");

    // Assert
    assert!(
        matches!(resident, Err(crate::MidgeError::ResourceLimit(_))),
        "{resident:?}"
    );
    assert!(
        matches!(spilled, Err(crate::MidgeError::ResourceLimit(_))),
        "{spilled:?}"
    );
    let tx = reopened
        .begin_tx(0, TransactionMode::ReadOnly)
        .expect("read transaction");
    assert!(tx.get(b"small").expect("read small").is_some());
    assert!(tx.get(b"resident").expect("read resident").is_none());
    assert!(tx.get(b"spilled").expect("read spilled").is_none());
}

#[test]
fn should_keep_accepted_cloud_commit_replayable_when_batch_is_between_half_and_full_limit() {
    // Arrange: replay bounds a resident batch by roughly twice its payload,
    // so a commit in (limit / 2, limit] is the band a frame-size check misses.
    let dir = tempfile::tempdir().expect("database directory");
    let mut engine = Engine::open(replay_bounded_options(dir.path())).expect("open writer");
    let limit = super::StartupWalReplay::writer_max_txn_bytes(&replay_bounded_options(dir.path()));

    // Act
    let committed = commit_one(&engine, b"mid", incompressible(limit * 3 / 5));
    engine
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shutdown writer");
    let reopened = Engine::open(replay_bounded_options(dir.path()))
        .expect("every accepted transaction must be replayable");

    // Assert
    let tx = reopened
        .begin_tx(0, TransactionMode::ReadOnly)
        .expect("read transaction");
    match committed {
        Ok(()) => assert!(tx.get(b"mid").expect("read mid").is_some()),
        Err(error) => assert!(
            matches!(error, crate::MidgeError::ResourceLimit(_)),
            "{error:?}"
        ),
    }
}

#[test]
fn should_reject_startup_publication_when_validity_expires_without_watchdog(
) -> crate::MidgeResult<()> {
    use crate::runtime::{StartupEvent, StartupObserver};
    use cntryl_midge_core::simulation::clock::SimulatedClock;
    use std::sync::Arc;

    #[derive(Debug)]
    struct Expire(SimulatedClock, Duration);
    impl StartupObserver for Expire {
        fn observe(&self, event: StartupEvent) {
            if matches!(event, StartupEvent::LeaseAcquired { .. }) {
                self.0.advance(self.1);
            }
        }
    }

    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let source = publish_wal(path, 3);
    let clock = SimulatedClock::new();
    let prior = options(path, 512 * 1024);
    let expiry = prior.lease_ttl() + prior.lease_clock_skew_tolerance() + Duration::from_secs(1);
    let opts = OpenOptions::cloud_simulated(path.join("db"), "bucket", "streaming-recovery")
        .cloud_wal_recovery_memory_budget(4 * MIB)
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .startup_observer_for_testing(Arc::new(Expire(clock, expiry)))
        .build()?;

    // Act
    let result = Engine::open(opts);

    // Assert
    let error = result
        .err()
        .expect("expired recovery must refuse admission");
    assert!(matches!(error, crate::MidgeError::Fenced(_)), "{error:?}");
    source.assert_unchanged(path);
    assert_eq!(selected::uncovered(path), vec![0; 3]);
    Ok(())
}
