use super::{
    default_cf, ensure_sqrzl_namespace, require_sqrzl, sqrzl_compaction_failpoint_test_lock,
    CloudProviderConfig, CloudStorageLocation, ColumnFamilyHandle, Engine, MemoryBudget,
    MidgeError, OpenOptions, TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const DISK: u64 = 8 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(10);
const HOLD: &str = "midge::compaction::after_private_output_verified";

#[test]
fn should_publish_disjoint_sqrzl_rewrite_when_first_worker_is_held() {
    // Arrange
    let _guard = sqrzl_compaction_failpoint_test_lock();
    let scenario = fail::FailScenario::setup();
    let label = "sqrzl-concurrent-compaction";
    require_sqrzl(label);
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-concurrent-compaction");
    ensure_sqrzl_namespace(&provider).unwrap();
    let prefix = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    let root = tempfile::tempdir().unwrap();
    let location = CloudStorageLocation::new(provider, prefix);
    let (entered, held) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let first = AtomicBool::new(true);
    fail::cfg_callback(HOLD, move || {
        if first.swap(false, Ordering::AcqRel) {
            let _ = entered.send(());
            let _ = released.recv_timeout(WAIT.saturating_mul(3));
        }
    })
    .unwrap();
    let mut engine = open(&root.path().join("writer"), &location, DISK, true);
    let first_family = default_cf(&engine);
    let second_family = engine.create_column_family("other").unwrap();
    seed_rewrite(&engine, &first_family);
    held.recv_timeout(WAIT)
        .expect("first rewrite staged output");
    let staged = engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .local_storage
        .unwrap();
    assert!(staged.usage.compaction_staging_reserved_bytes > 0);
    assert!(staged.usage.compaction_staging_reserved_bytes < DISK / 2);

    // Act
    seed_rewrite(&engine, &second_family);
    let other_published = wait_for_level_one(&engine, second_family.id(), WAIT);
    release.send(()).unwrap();
    fail::remove(HOLD);

    // Assert
    assert!(
        other_published,
        "second family must publish while the first worker is held"
    );
    engine.compact_all().unwrap();
    engine.shutdown(WAIT).unwrap();
    let mut reopened = open(&root.path().join("replacement"), &location, DISK, false);
    for name in ["default", "other"] {
        let family = reopened.get_column_family(name).unwrap();
        let read = reopened
            .begin_tx(family.id(), TransactionMode::ReadOnly)
            .unwrap();
        for index in 0u8..4 {
            assert_eq!(
                read.get(&[index]).unwrap().as_deref(),
                Some(&[index; 4096][..])
            );
        }
        assert_eq!(read.get(b"overlap").unwrap().as_deref(), Some(&[3][..]));
    }
    reopened.shutdown(WAIT).unwrap();
    scenario.teardown();
}

#[test]
fn should_backpressure_oversized_sqrzl_rewrite_when_staging_cannot_hold_both_copies() {
    use rand::{rngs::StdRng, RngExt, SeedableRng};
    // Arrange: overlap two immutables that each contain a large random value.
    let label = "sqrzl-oversized-compaction";
    require_sqrzl(label);
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-oversized-compaction");
    ensure_sqrzl_namespace(&provider).unwrap();
    let location = CloudStorageLocation::new(
        provider,
        format!("engine/{label}/{}/", uuid::Uuid::new_v4()),
    );
    let root = tempfile::tempdir().unwrap();
    let mut source = open(
        &root.path().join("source"),
        &location,
        32 * 1024 * 1024,
        false,
    );
    let family = default_cf(&source);
    let mut value = vec![0; 768 * 1024];
    StdRng::seed_from_u64(1214).fill(&mut value[..]);
    for generation in 0..2u8 {
        let mut write = source
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .unwrap();
        write.put(b"large".to_vec(), value.clone(), None).unwrap();
        write
            .put(b"overlap".to_vec(), vec![generation], None)
            .unwrap();
        write.commit(WriteOptions::strict()).unwrap();
        source.flush_cf(&family).unwrap();
    }
    source.shutdown(WAIT).unwrap();
    let mut constrained = open(
        &root.path().join("constrained"),
        &location,
        512 * 1024,
        false,
    );
    let before = constrained.metrics().get_storage_layout().unwrap();

    // Act
    let rejected = constrained.compact_all();

    // Assert
    assert!(
        matches!(rejected, Err(MidgeError::NoSpace(ref reason))
        if reason.contains("cloud compaction requires disk capacity")),
        "{rejected:?}"
    );
    let after = constrained.metrics().get_storage_layout().unwrap();
    assert_eq!(after.levels[0].file_count, before.levels[0].file_count);
    assert!(after.levels.iter().all(|level| level.level == 0));
    constrained.shutdown(WAIT).unwrap();
    let mut recovered = open(&root.path().join("fresh"), &location, DISK, false);
    let read = recovered
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        read.get(b"large").unwrap().as_deref(),
        Some(value.as_slice())
    );
    assert_eq!(read.get(b"overlap").unwrap().as_deref(), Some(&[1][..]));
    drop(read);
    recovered.shutdown(WAIT).unwrap();
}

fn open(cache: &Path, location: &CloudStorageLocation, disk: u64, background: bool) -> Engine {
    Engine::open(
        OpenOptions::cloud(cache, location.clone())
            .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
            .local_storage_budget(disk)
            .compaction_concurrency_for_testing(2)
            .background_compaction_for_testing(background)
            .storage_io_timeout_for_testing(Duration::from_secs(4))
            .runtime_response_timeout_for_testing(WAIT)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn seed_rewrite(engine: &Engine, family: &ColumnFamilyHandle) {
    for index in 0u8..4 {
        let mut write = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .unwrap();
        write.put(vec![index], vec![index; 4096], None).unwrap();
        // Overlapping source ranges force a rewrite instead of a manifest move.
        write.put(b"overlap".to_vec(), vec![index], None).unwrap();
        write.commit(WriteOptions::strict()).unwrap();
        engine.flush_cf(family).unwrap();
    }
}

fn wait_for_level_one(engine: &Engine, family: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let layout = engine.metrics().get_storage_layout().unwrap();
        if layout
            .levels
            .iter()
            .any(|level| level.level == 1 && level.files.iter().any(|file| file.cf_id == family))
        {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}
