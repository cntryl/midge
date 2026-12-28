use crate::{Engine, OpenOptions, TransactionMode};
use std::time::Duration;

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
    use cntryl_midge_durability::metadata::{frontiers::FamilyFrontier, ManifestPersistence};

    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let timeout = Duration::from_secs(30);
    let small = downsizing_options(path, 256 * MIB, 24 * MIB as u64)?;
    Engine::open(small.clone())?.shutdown(timeout)?;
    let segment = publish_records(path, || large_transaction_records(true));
    assert!(segment.len() > 24 * MIB);
    let catalog_key = cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY;
    let catalog_path = path.join("cloud_store").join(catalog_key);
    let catalog_bytes = std::fs::read(&catalog_path)?;
    let catalog =
        cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(&catalog_bytes)
            .map_err(|error| crate::MidgeError::Internal(error.to_string()))?;
    let key = catalog.entries()[0].object_key();

    // Act
    let result = Engine::open(small);

    // Assert: WAL evidence remains authoritative and the whole unit can retry.
    assert!(matches!(result, Err(crate::MidgeError::NoSpace(_))));
    let manifest = ManifestPersistence::load(path).map_err(crate::MidgeError::RecoveryFailed)?;
    assert!(manifest.files.is_empty());
    assert_eq!(
        manifest.flush_frontiers().get(0)?,
        FamilyFrontier::Live {
            through_sequence: 0
        }
    );
    assert_eq!(std::fs::read(path.join("cloud_store").join(key))?, segment);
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
    OpenOptions::cloud_simulated(path, "bucket", "downsizing")
        .memory_budget(crate::MemoryBudget::Bytes(memory))
        .local_storage_budget(disk)
        .background_compaction(false)
        .build()
}

fn recover_acknowledged_large_transaction(split: bool) -> crate::MidgeResult<()> {
    // Arrange: the catalog holds the entire transaction and no SST coverage.
    let legacy = tempfile::tempdir()?;
    let cache = tempfile::tempdir()?;
    let next_cache = tempfile::tempdir()?;
    let opts = |path, memory| downsizing_options(path, memory, 160 * MIB as u64);
    let timeout = Duration::from_secs(30);
    Engine::open(opts(legacy.path(), 16 * 1024 * MIB)?)?.shutdown(timeout)?;
    let segment = publish_records(legacy.path(), || large_transaction_records(split));
    assert!(segment.len() > 32 * MIB);
    drop(segment);
    std::fs::rename(
        legacy.path().join("cloud_store"),
        cache.path().join("cloud_store"),
    )?;

    // Act and assert: each open installs every acknowledged value, and the
    // committed frontier covers the oversized unit only with all its SSTs.
    check_downsized_reopen(cache.path(), opts(cache.path(), 256 * MIB)?, timeout)?;
    std::fs::rename(
        cache.path().join("cloud_store"),
        next_cache.path().join("cloud_store"),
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
    use cntryl_midge_durability::metadata::{frontiers::FamilyFrontier, ManifestPersistence};

    let mut engine = Engine::open(options)?;
    let manifest = ManifestPersistence::load(path).map_err(crate::MidgeError::RecoveryFailed)?;
    assert!(
        manifest.files.len() > 1,
        "oversized unit must span bounded SSTs"
    );
    assert_eq!(
        manifest.flush_frontiers().get(0)?,
        FamilyFrontier::Live {
            through_sequence: DOWNSIZE_ROWS + 2
        },
    );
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

fn large_transaction_records(split: bool) -> Vec<cntryl_midge_durability::wal::WalRecord> {
    use bytes::Bytes;
    use cntryl_midge_durability::wal::{WalOpKind, WalRecord};

    let marker = |op, sequence, value| {
        let mut record = WalRecord::new(op, Bytes::new(), value, sequence);
        record.txn_id = Some(1);
        record
    };
    let commit_sequence = DOWNSIZE_ROWS + 2;
    let mut rows: Vec<_> = (2..commit_sequence)
        .map(|sequence| {
            let mut record = WalRecord::new(
                WalOpKind::Put,
                Bytes::copy_from_slice(&sequence.to_be_bytes()),
                Some(Bytes::from(large_recovery_value(
                    sequence,
                    DOWNSIZE_VALUE_BYTES,
                ))),
                sequence,
            );
            record.txn_id = Some(1);
            record
        })
        .collect();
    if split {
        rows.insert(0, marker(WalOpKind::TxnBegin, 1, None));
        rows.push(marker(WalOpKind::TxnCommit, commit_sequence, None));
        rows
    } else {
        let payload = cntryl_midge_durability::wal::encoding::encode_txn_batch_payload(
            1,
            1,
            commit_sequence,
            0,
            &rows,
        )
        .expect("encode resident transaction");
        vec![marker(WalOpKind::TxnBatch, commit_sequence, Some(payload))]
    }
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
    OpenOptions::cloud_simulated(path, "bucket", "streaming-recovery")
        .local_storage_budget(budget)
        .with_memtable_size_limit(64 * 1024)
        .background_compaction(false)
        .build()
        .expect("options")
}

fn publish_wal(path: &std::path::Path, records: u64) -> Vec<u8> {
    publish_records(path, || (1..=records).map(record).collect())
}

fn record(sequence: u64) -> cntryl_midge_durability::wal::WalRecord {
    cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from(sequence.to_be_bytes().to_vec()),
        Some(bytes::Bytes::from(value(sequence))),
        sequence,
    )
}

/// Publish sealed segments `(id, bytes, last sequence)`, written by the
/// catalog's epoch, and drop the local WAL cache.
fn publish_segments(path: &std::path::Path, segments: &[(u64, Vec<u8>, u64)]) {
    let catalog_path = path.join("cloud_store/wal/publication-catalog.v1.json");
    let mut catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(&catalog_path).expect("read catalog"),
    )
    .expect("decode catalog");
    for (id, bytes, maximum) in segments {
        // The catalog chains each entry onto its head, whatever the object's
        // own header links.
        let link = cntryl_midge_durability::wal::format::segment::footer_link(bytes)
            .expect("scan a published segment")
            .expect("a published segment is sealed");
        assert_eq!((link.id, link.last_seq), (*id, *maximum));
        let publication = cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::describing(
            &cntryl_midge_durability::wal::cloud_segment::SegmentValidation {
                writer_epoch: catalog.fencing_epoch(),
                prev: catalog.head(),
                facts: cntryl_midge_durability::wal::format::segment::sealed_footer(bytes)
                    .unwrap()
                    .unwrap()
                    .sealed_facts(),
            },
            bytes,
        );
        let object = path.join("cloud_store").join(publication.object_key());
        std::fs::create_dir_all(object.parent().expect("parent")).expect("object directory");
        std::fs::write(object, bytes).expect("publish WAL");
        catalog
            .append_run(catalog.fencing_epoch(), &[publication])
            .expect("publish to the catalog");
    }
    let encoded = catalog.encode().expect("encode catalog");
    std::fs::write(catalog_path, &encoded).expect("publish catalog");
    std::fs::write(
        path.join("cloud_store/wal/publication-catalog.v1.mirror.json"),
        &encoded,
    )
    .expect("publish catalog mirror");
    std::fs::remove_dir_all(path.join("wal")).expect("drop the local WAL cache");
}

#[test]
fn should_set_aside_cataloged_segment_that_breaks_the_chain_when_salvaging() {
    // Arrange: the catalog chains segment 2 onto segment 1, but segment 2's
    // object links another segment 1. Planning admits the chain before
    // anything replays (#844), so salvage never replays past the break.
    let dir = tempfile::tempdir().expect("database directory");
    let opts = options(dir.path(), 1024 * 1024);
    let mut engine = Engine::open(opts).expect("initialize metadata");
    engine
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shutdown");
    drop(engine);
    let epoch = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(
            dir.path()
                .join("cloud_store/wal/publication-catalog.v1.json"),
        )
        .expect("read catalog"),
    )
    .expect("decode catalog")
    .fencing_epoch();
    let (first, link) = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        1,
        epoch,
        cntryl_midge_durability::wal::format::ChainLink::GENESIS,
    )
    .record(&record(1))
    .seal();
    let forged = cntryl_midge_durability::wal::format::ChainLink {
        digest: [0x42; 16],
        ..link
    };
    let (second, _) =
        cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(2, epoch, forged)
            .record(&record(2))
            .seal();
    publish_segments(dir.path(), &[(1, first, 1), (2, second, 2)]);
    let salvage = OpenOptions::cloud_simulated(dir.path(), "bucket", "streaming-recovery")
        .local_storage_budget(1024 * 1024)
        .with_memtable_size_limit(64 * 1024)
        .background_compaction(false)
        .recovery_policy(crate::RecoveryPolicy::Salvage)
        .build()
        .expect("salvage options");

    // Act
    let result = Engine::open(salvage);

    // Assert: segment 1 replays; segment 2 is set aside, not replayed.
    let engine = result.expect("salvage sets the break aside");
    let cf = engine.get_column_family("default").expect("default family");
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read transaction");
    assert!(tx.get(&1_u64.to_be_bytes()).expect("read 1").is_some());
    assert!(tx.get(&2_u64.to_be_bytes()).expect("read 2").is_none());
}

fn publish_records(
    path: &std::path::Path,
    make_records: impl FnOnce() -> Vec<cntryl_midge_durability::wal::WalRecord>,
) -> Vec<u8> {
    let catalog_path = path.join("cloud_store/wal/publication-catalog.v1.json");
    let mut catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(&catalog_path).expect("read catalog"),
    )
    .expect("decode catalog");
    let records = make_records();
    let maximum = records
        .iter()
        .map(|record| record.seq)
        .max()
        .expect("records");
    let mut segment = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        1,
        catalog.fencing_epoch(),
        cntryl_midge_durability::wal::format::ChainLink::GENESIS,
    );
    for record in &records {
        segment = segment.record(record);
    }
    let (bytes, _) = segment.seal();
    let publication =
        cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::from_sealed_bytes(&bytes)
            .expect("sealed WAL");
    assert_eq!(publication.max_sequence(), maximum);
    let object = path.join("cloud_store").join(publication.object_key());
    std::fs::create_dir_all(object.parent().expect("parent")).expect("object directory");
    std::fs::write(object, &bytes).expect("publish WAL");
    catalog
        .append_run(catalog.fencing_epoch(), &[publication])
        .expect("publish to the catalog");
    let encoded = catalog.encode().expect("encode catalog");
    std::fs::write(catalog_path, &encoded).expect("publish catalog");
    std::fs::write(
        path.join("cloud_store/wal/publication-catalog.v1.mirror.json"),
        &encoded,
    )
    .expect("publish catalog mirror");
    // The segment comes from a writer whose cache is not this one, so this
    // cache starts its WAL history again, past the published segment.
    std::fs::remove_dir_all(path.join("wal")).expect("drop the local WAL cache");
    bytes
}

#[test]
fn should_recover_single_cloud_wal_larger_than_configured_local_disk() {
    for budget in [256 * 1024_u64, 512 * 1024] {
        // Arrange
        let dir = tempfile::tempdir().expect("database directory");
        let opts = options(dir.path(), budget);
        let mut engine = Engine::open(opts.clone()).expect("initialize metadata");
        engine
            .shutdown(std::time::Duration::from_secs(10))
            .expect("shutdown");
        drop(engine);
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
        assert!(
            !dir.path().join("cloud_recovery/wal").exists(),
            "replay must not stage the remote backlog"
        );
        assert!(
            std::fs::read_dir(dir.path().join("cloud_store/sst"))
                .expect("checkpoint directory")
                .count()
                > 1
        );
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
    let opts = options(dir.path(), 256 * 1024);
    let mut engine = Engine::open(opts.clone()).expect("initialize metadata");
    engine
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shutdown");
    drop(engine);
    let records = 384;
    let source = publish_wal(dir.path(), records);
    let catalog_path = dir
        .path()
        .join("cloud_store/wal/publication-catalog.v1.json");
    let before = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(&catalog_path).expect("catalog"),
    )
    .expect("decode");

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
    let after = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(&catalog_path).expect("catalog"),
    )
    .expect("decode");
    assert_eq!(
        before.entries(),
        after.entries(),
        "checkpoints cannot retire source WAL"
    );
    assert_eq!(
        std::fs::read(
            dir.path()
                .join("cloud_store")
                .join(after.entry(1).unwrap().object_key())
        )
        .expect("source WAL"),
        source
    );
    expire_child_lease(dir.path());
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
fn expire_child_lease(path: &std::path::Path) {
    let lease = cntryl_midge_storage::simulated::simulated_cloud_root(path)
        .join(cntryl_midge_core::cloud_layout::CloudObjectLayout::LEASE_OBJECT_KEY);
    let text = std::fs::read_to_string(&lease).expect("crashed lease record");
    let text = text
        .lines()
        .map(|line| {
            if line.starts_with("acquired: ") {
                "acquired: 1970-01-01T00:00:00Z"
            } else if line.starts_with("expires: ") {
                "expires: 1970-01-01T00:00:00Z"
            } else {
                line
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(lease, text).expect("expire crashed lease");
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
            let metadata = entry.metadata().expect("working metadata");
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
    let mut engine = Engine::open(options(dir.path(), budget)).expect("initialize metadata");
    engine
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shutdown");
    drop(engine);
    let source = publish_wal(dir.path(), 384);
    assert!(source.len() as u64 > 3 * budget);

    // Act
    let output = checkpoint_child(dir.path(), budget, true);

    // Assert
    assert_child_output(&output, 0);
    assert_observed_peak(dir.path(), budget);
    assert!(!dir.path().join("cloud_recovery/wal").exists());
}

#[cfg(feature = "failpoints")]
fn publish_two_family_records(path: &std::path::Path, second_id: u32) -> Vec<u8> {
    publish_records(path, || {
        // A transaction is single-family (#843): the default family's write
        // stands alone and the second family's commits as its own batch.
        let mut first = record(1);
        first.key = bytes::Bytes::from_static(b"atomic");
        let mut operation = record(3);
        operation.txn_id = Some(1);
        operation.key = bytes::Bytes::from_static(b"atomic");
        operation.cf_id = second_id;
        let payload = cntryl_midge_durability::wal::encoding::encode_txn_batch_payload(
            1,
            2,
            4,
            second_id,
            &[operation],
        )
        .expect("transaction payload");
        let mut batch = cntryl_midge_durability::wal::WalRecord::new(
            cntryl_midge_durability::wal::WalOpKind::TxnBatch,
            bytes::Bytes::from_static(b"txn"),
            Some(payload),
            4,
        );
        batch.txn_id = Some(1);
        batch.cf_id = second_id;
        [first, batch]
            .into_iter()
            .chain((5..=384).map(record))
            .collect()
    })
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_every_family_after_only_first_family_checkpoint_is_published() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let budget = 256 * 1024;
    let opts = options(dir.path(), budget);
    let mut engine = Engine::open(opts.clone()).expect("initialize metadata");
    let second_id = engine
        .create_column_family("second")
        .expect("second family")
        .id();
    engine
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shutdown");
    drop(engine);
    let source = publish_two_family_records(dir.path(), second_id);
    let catalog_path = dir
        .path()
        .join("cloud_store/wal/publication-catalog.v1.json");
    let before = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(&catalog_path).expect("catalog"),
    )
    .expect("decode catalog");

    // Act
    let output = checkpoint_child(dir.path(), budget, false);

    // Assert
    assert_child_output(&output, 73);
    assert_observed_peak(dir.path(), budget);
    let manifest = cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path())
        .expect("checkpoint manifest");
    assert!(manifest.files.iter().any(|file| file.cf_id == 0));
    assert!(
        !manifest.files.iter().any(|file| file.cf_id == second_id),
        "crash must interrupt publication between transaction families"
    );
    let after = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(catalog_path).expect("catalog"),
    )
    .expect("decode catalog");
    assert_eq!(
        before.entries(),
        after.entries(),
        "partial family checkpoint cannot retire source WAL"
    );
    assert_eq!(
        std::fs::read(
            dir.path()
                .join("cloud_store")
                .join(after.entry(1).unwrap().object_key())
        )
        .expect("source WAL"),
        source
    );
    expire_child_lease(dir.path());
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
fn spilled_options(path: &std::path::Path) -> OpenOptions {
    OpenOptions::cloud_simulated(path, "bucket", "streaming-recovery")
        .local_storage_budget(4 * 1024 * 1024)
        .transaction_memory_pool_size(8 * 1024)
        .with_memtable_size_limit(8 * 1024)
        .background_compaction(false)
        .build()
        .expect("spilled options")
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
    let engine = Engine::open(spilled_options(&path)).expect("open spill writer");
    fail::cfg("midge::flush_worker::before_build", "pause").expect("pause SST publication");
    let mut tx = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("spilled transaction");

    // Act
    tx.put(b"spilled".to_vec(), spilled_value(), None)
        .expect("spill value larger than transaction pool");
    tx.commit(crate::WriteOptions::cloud_strict())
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
    let opts = spilled_options(dir.path());

    // Act
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_cloud_durable_spilled_transaction_in_child", "--nocapture"])
        .env("MIDGE_RECOVERY_SPILL_CHILD", dir.path()).output().expect("run spill child");
    assert_child_output(&output, 74);
    assert!(dir.path().join("spill-commit-observed").exists());
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(
            dir.path()
                .join("cloud_store/wal/publication-catalog.v1.json"),
        )
        .expect("catalog"),
    )
    .expect("decode catalog");
    assert!(
        !catalog.entries().is_empty(),
        "accepted transaction must have replayable remote WAL"
    );
    let manifest =
        cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path()).expect("manifest");
    assert!(
        manifest.files.is_empty(),
        "test must recover spilled transaction from WAL"
    );
    expire_child_lease(dir.path());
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
        let opts = options(dir.path(), budget);
        let mut engine = Engine::open(opts.clone()).expect("initialize metadata");
        engine
            .shutdown(std::time::Duration::from_secs(10))
            .expect("shutdown seed");
        drop(engine);
        publish_wal(dir.path(), 384);

        // Act
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", "engine::startup::streaming_recovery::tests::should_exit_after_durable_recovery_checkpoint_in_child", "--nocapture"])
            .env("MIDGE_RECOVERY_CHECKPOINT_CHILD", dir.path())
            .env("MIDGE_RECOVERY_CHECKPOINT_BUDGET", budget.to_string())
            .env("MIDGE_RECOVERY_CRASH_POINT", crash_point)
            .output().expect("crash child");
        assert_child_output(&output, 73);
        let before = cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path())
            .expect("crashed manifest");
        let cloud_ssts = dir.path().join("cloud_store/sst");
        let orphan_names: Vec<_> = std::fs::read_dir(&cloud_ssts)
            .into_iter()
            .flatten()
            .map(|entry| {
                entry
                    .expect("cloud SST")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| !before.files.iter().any(|file| &file.name == name))
            .collect();
        expire_child_lease(dir.path());
        let mut recovered = Engine::open(opts).expect("resume interrupted recovery");

        // Assert
        let after = cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path())
            .expect("recovered manifest");
        assert!(
            after.next_sst_seqs.get(&0) >= before.next_sst_seqs.get(&0),
            "{crash_point}"
        );
        for orphan in orphan_names {
            assert!(
                !after.files.iter().any(|file| file.name == orphan),
                "orphan name reused after {crash_point}: {orphan}"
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
        .storage_io_timeout(std::time::Duration::from_secs(10))
        .runtime_response_timeout(std::time::Duration::from_mins(1))
        .background_compaction(false)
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
    tx.commit(crate::WriteOptions::cloud_strict())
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
    tx.commit(crate::WriteOptions::cloud_strict())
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
    let crashed = cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path())
        .expect("crashed manifest");
    let orphans: Vec<String> = std::fs::read_dir(dir.path().join("cloud_store/sst"))
        .into_iter()
        .flatten()
        .map(|entry| {
            entry
                .expect("cloud SST")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| !crashed.files.iter().any(|file| &file.name == name))
        .collect();
    assert!(
        !orphans.is_empty(),
        "the child must leave an uploaded, unpublished SST"
    );
    expire_child_lease(dir.path());

    // Act
    let mut engine = Engine::open(options(dir.path(), 4 * 1024 * 1024))
        .expect("reopen after crash between upload and publication");
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("write");
    tx.put(b"after-crash".to_vec(), value(2), None)
        .expect("put");
    tx.commit(crate::WriteOptions::cloud_strict())
        .expect("cloud acknowledgment");
    engine
        .flush_cf(&cf)
        .expect("flush must not collide with the orphaned SST name");

    // Assert
    let recovered =
        cntryl_midge_durability::metadata::ManifestPersistence::load(dir.path()).expect("manifest");
    for orphan in &orphans {
        assert!(
            !recovered.files.iter().any(|file| &file.name == orphan),
            "orphaned SST name reused: {orphan}"
        );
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
        .background_compaction(false)
}

fn incompressible(len: usize) -> Vec<u8> {
    value(7).into_iter().cycle().take(len).collect()
}

fn commit_one(engine: &Engine, key: &[u8], value: Vec<u8>) -> crate::MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value, None)?;
    tx.commit(crate::WriteOptions::cloud_strict())
}

#[test]
fn should_replay_only_admitted_writes_when_cloud_topologies_share_the_same_limit(
) -> crate::MidgeResult<()> {
    use cntryl_midge_storage::simulation::SimulatedObjectStore;

    for provider in [false, true] {
        for spilled in [false, true] {
            // Arrange
            let dir = tempfile::tempdir()?;
            let builder = if provider {
                let store = SimulatedObjectStore::eager();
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
                builder = builder.transaction_memory_pool_size(8 * 1024);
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
fn should_reject_startup_publication_when_validity_expires_without_watchdog() {
    // Arrange
    let validity = std::sync::Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
    validity
        .activate(
            1,
            std::time::Instant::now() + std::time::Duration::from_mins(1),
        )
        .unwrap();
    let config = crate::runtime::RuntimeConfig {
        writer_epoch: 1,
        lease_validity: Some(std::sync::Arc::clone(&validity)),
        lease_healthy: Some(std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
            true,
        ))),
        ..crate::runtime::RuntimeConfig::default()
    };
    validity.expire_for_test();
    // Act
    let result = super::validate_lease(&config);
    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Fenced(_))
    ));
}
