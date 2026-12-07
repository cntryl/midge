#![cfg(all(feature = "cloud-all", feature = "sqrzl-tests"))]

#[cfg(feature = "failpoints")]
#[path = "common/crash.rs"]
pub mod crash;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/streamed_compaction_crash.rs"]
mod streamed_cloud_compaction_crash;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/concurrent_compaction.rs"]
mod concurrent_compaction;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/downsized_wal.rs"]
mod downsized_wal;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/overlapped_memory.rs"]
mod overlapped_memory;

#[cfg(feature = "failpoints")]
use cntryl_midge::MidgeError;
use cntryl_midge::{
    Bytes, CloudProviderConfig, CloudStorageLocation, CloudStorageTopology, ColumnFamilyHandle,
    Engine, MemoryBudget, OciCredentialSource, OpenOptions, RecoveryPolicy, TransactionMode,
    WriteOptions,
};
use std::path::PathBuf;
use std::time::Duration;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/operational.rs"]
mod operational;

#[path = "cloud_provider_engine_qualification/startup_deadline.rs"]
mod startup_deadline;

#[cfg(feature = "failpoints")]
#[path = "cloud_provider_engine_qualification/authority_publication.rs"]
mod authority_publication;

#[test]
fn should_recover_upgraded_format_10_from_a_fresh_provider_cache() {
    // Arrange
    let label = "sqrzl-format-10-upgrade";
    require_sqrzl(label);
    let providers = [
        CloudProviderConfig::sqrzl_s3("midge-sqrzl-format-10-s3"),
        CloudProviderConfig::sqrzl_azure("midge-sqrzl-format-10-azure"),
        CloudProviderConfig::sqrzl_gcs_json("midge-sqrzl-format-10-gcs-json"),
        CloudProviderConfig::sqrzl_gcs("midge-sqrzl-format-10-gcs-xml"),
    ];

    // Act
    for provider in &providers {
        check_format_10_provider_upgrade(label, provider);
    }

    // Assert
    // The helper verifies both writes and the selected format after cache loss.
}

fn check_format_10_provider_upgrade(label: &str, provider: &CloudProviderConfig) {
    let namespace = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    ensure_sqrzl_namespace(provider)
        .unwrap_or_else(|error| panic!("{label}: preparing {provider:?}: {error}"));
    let root = tempfile::tempdir().expect("provider cache directories");
    let options = |cache: &str| {
        OpenOptions::cloud(
            root.path().join(cache),
            CloudStorageLocation::new(provider.clone(), namespace.clone()),
        )
        .recovery_policy(RecoveryPolicy::Strict)
        .build()
        .expect("provider upgrade options")
    };
    let timeout = Duration::from_secs(45);
    let mut legacy = Engine::open(options("legacy")).expect("open FORMAT 9");
    let family = legacy
        .create_column_family("archives")
        .expect("create family");
    put_upgrade_value(&legacy, &family, b"legacy");
    legacy.shutdown(timeout).expect("close FORMAT 9");

    begin_provider_format_10_upgrade(&options("upgrade"), timeout);
    let mut current = Engine::open(options("current"))
        .unwrap_or_else(|error| panic!("{label}: opening {provider:?}: {error}"));
    let family = current
        .get_column_family("archives")
        .expect("upgraded family");
    put_upgrade_value(&current, &family, b"current");
    current.shutdown(timeout).expect("close upgraded database");

    let mut recovered = Engine::open(options("recovered")).expect("recover upgraded database");
    let family = recovered
        .get_column_family("archives")
        .expect("recovered family");
    let read = recovered
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in [b"legacy".as_slice(), b"current".as_slice()] {
        assert_eq!(
            read.get(key).expect("read acknowledged value"),
            Some(Bytes::from_static(key))
        );
    }
    drop(read);
    assert_eq!(
        std::fs::read(root.path().join("recovered/FORMAT")).expect("hydrated FORMAT marker"),
        b"midge-format-version=10\n"
    );
    recovered
        .shutdown(timeout)
        .expect("close recovered database");
}

fn begin_provider_format_10_upgrade(options: &OpenOptions, timeout: Duration) {
    #[cfg(feature = "failpoints")]
    {
        let _guard = sqrzl_compaction_failpoint_test_lock();
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::format10::after_pending_cloud_gate", "return")
            .expect("interrupt migration after the compatibility gate becomes durable");
        let result = Engine::upgrade_format_9(options, timeout);
        drop(scenario);
        assert!(matches!(result, Err(MidgeError::Internal(message))
            if message == "interrupted after durable pending FORMAT 10 gate"));
        // The next ordinary startup must resume the explicit migration.
    }
    #[cfg(not(feature = "failpoints"))]
    Engine::upgrade_format_9(options, timeout).expect("upgrade provider metadata");
}

fn put_upgrade_value(engine: &Engine, family: &ColumnFamilyHandle, key: &'static [u8]) {
    let mut write = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin write");
    write
        .put(key.to_vec(), key.to_vec(), None)
        .expect("put upgrade value");
    write
        .commit(WriteOptions::cloud_strict())
        .expect("commit upgrade value");
    engine.flush_cf(family).expect("flush upgrade value");
}

#[test]
fn should_recover_engine_from_sqrzl_s3_after_local_cache_loss() {
    // Arrange
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-s3");

    // Act
    engine_recovers_from_provider_after_local_cache_loss("sqrzl-engine", provider, true, true);

    // Assert
    // The helper performs the provider-backed recovery assertions.
}

#[test]
fn should_recover_spilled_cloud_strict_transaction_when_sqrzl_cache_is_lost() {
    // Arrange
    let label = "sqrzl-spilled-sync";
    require_sqrzl(label);
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-spilled-sync");
    ensure_sqrzl_namespace(&provider).expect("prepare Sqrzl spill namespace");
    let prefix = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    let directory = tempfile::tempdir().unwrap();
    let options = |cache: &str| {
        OpenOptions::cloud(
            directory.path().join(cache),
            CloudStorageLocation::new(provider.clone(), prefix.clone()),
        )
        .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
        .transaction_memory_pool_size(8 * 1024)
        .build()
        .unwrap()
    };
    let mut engine = Engine::open(options("original")).unwrap();
    let mut writer = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    for key in 0_u8..64 {
        writer.put(vec![key], vec![key; 2048], None).unwrap();
    }
    let scratch = directory.path().join("original/txn");
    assert!(scratch.read_dir().unwrap().next().is_some());

    // Act
    writer.commit(WriteOptions::cloud_strict()).unwrap();
    let cleaned = scratch.read_dir().unwrap().next().is_none();
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    let recovered = Engine::open(options("fresh")).unwrap();
    let reader = recovered.begin_tx(0, TransactionMode::ReadOnly).unwrap();

    // Assert
    assert!(
        cleaned,
        "terminal commit releases its private scratch files"
    );
    for key in 0_u8..64 {
        assert_eq!(
            reader.get(&[key]).unwrap().unwrap().as_ref(),
            vec![key; 2048]
        );
    }
}

#[test]
fn should_recover_engine_from_sqrzl_azure_after_local_cache_loss() {
    // Arrange
    let provider = CloudProviderConfig::sqrzl_azure("midge-sqrzl-engine-azure");

    // Act
    engine_recovers_from_provider_after_local_cache_loss(
        "sqrzl-engine-azure",
        provider,
        true,
        true,
    );

    // Assert
    // The helper performs first acquisition and cache-loss recovery assertions.
}

#[test]
fn should_replay_published_azure_wal_after_complete_local_cache_loss() {
    use cntryl_midge::__internal::wal::catalog::{CatalogEntry, WalPublicationCatalog};
    use cntryl_midge::__internal::wal::segment::SegmentBuilder;
    use cntryl_midge::__internal::wal::{WalOpKind, WalRecord};
    use cntryl_midge::CloudObjectLayout;

    // Arrange: initialize real provider metadata and an SST, then use the
    // existing native segment fixture to publish a WAL-only recovery record.
    require_sqrzl("azure-wal-recovery");
    let container = "midge-sqrzl-engine-azure-wal";
    let provider = CloudProviderConfig::sqrzl_azure(container);
    ensure_sqrzl_namespace(&provider).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let prefix = format!("engine/azure-wal/{}/", uuid::Uuid::new_v4());
    let options = || real_cloud_engine_options(cache.clone(), provider.clone(), prefix.clone());
    let mut engine = Engine::open(options()).unwrap();
    let cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"sst-key".to_vec(), b"sst-value".to_vec(), None)
        .unwrap();
    tx.commit(WriteOptions::cloud_strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    let metrics = engine.metrics().get_runtime_metrics().unwrap();
    let sequence = metrics.current_sequence + 1;
    let next_segment = metrics.wal_current_segment_id + 1;
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    let request = |method, key: &str, body: &[u8]| {
        signed_azure_request(
            method,
            &format!("/admin/{container}/{prefix}{key}"),
            "",
            body,
            vec![("x-ms-blob-type", "BlockBlob")],
        )
        .unwrap()
    };
    let mut catalog = WalPublicationCatalog::decode(&request(
        "GET",
        CloudObjectLayout::WAL_CATALOG_OBJECT_KEY,
        &[],
    ))
    .unwrap();
    let epoch = catalog.fencing_epoch();
    let sequence = sequence.max(catalog.head().last_seq + 1);
    let (wal, _) = SegmentBuilder::new(
        catalog.next_segment_id().max(next_segment),
        epoch,
        catalog.head(),
    )
    .record(&WalRecord::new(
        WalOpKind::Put,
        b"wal-key".as_slice().into(),
        Some(b"wal-value".as_slice().into()),
        sequence,
    ))
    .seal();
    let entry = CatalogEntry::from_sealed_bytes(&wal).unwrap();
    request("PUT", &entry.object_key(), &wal);
    assert!(catalog.append(epoch, &[entry]).unwrap());
    let bytes = catalog.encode().unwrap();
    request("PUT", CloudObjectLayout::WAL_CATALOG_OBJECT_KEY, &bytes);
    request(
        "PUT",
        CloudObjectLayout::WAL_CATALOG_MIRROR_OBJECT_KEY,
        &bytes,
    );

    // Act: neither the SST cache nor a local WAL can supply the values.
    std::fs::remove_dir_all(&cache).unwrap();
    let mut reopened = Engine::open(options()).unwrap();
    let read = reopened
        .begin_tx(default_cf(&reopened).id(), TransactionMode::ReadOnly)
        .unwrap();

    // Assert: remote SST recovery and native published-WAL replay both ran.
    assert_eq!(
        read.get(b"sst-key").unwrap().as_deref(),
        Some(b"sst-value".as_slice())
    );
    assert_eq!(
        read.get(b"wal-key").unwrap().as_deref(),
        Some(b"wal-value".as_slice())
    );
    drop(read);
    reopened.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn should_recover_engine_from_sqrzl_gcs_json_after_local_cache_loss() {
    // Arrange
    let provider = CloudProviderConfig::sqrzl_gcs_json("midge-sqrzl-engine-gcs-json");

    // Act
    engine_recovers_from_provider_after_local_cache_loss(
        "sqrzl-engine-gcs-json",
        provider,
        true,
        true,
    );

    // Assert
    // The helper performs first acquisition and cache-loss recovery assertions.
}

#[test]
fn should_recover_engine_from_sqrzl_gcs_xml_after_local_cache_loss() {
    // Arrange
    let provider = CloudProviderConfig::sqrzl_gcs("midge-sqrzl-engine-gcs-xml");

    // Act
    engine_recovers_from_provider_after_local_cache_loss(
        "sqrzl-engine-gcs-xml",
        provider,
        true,
        true,
    );

    // Assert
    // The helper performs first acquisition and cache-loss recovery assertions.
}

#[test]
fn should_recover_engine_from_sqrzl_oci_after_local_cache_loss() {
    // Arrange
    let provider = CloudProviderConfig::oci_object_storage(
        "sqrzl",
        "midge-sqrzl-engine-oci",
        "us-east-1",
        OciCredentialSource::access_key("admin", "easy-peasy"),
    )
    .with_endpoint("http://127.0.0.1:9000")
    .expect("OCI supports endpoint overrides");

    // Act
    engine_recovers_from_provider_after_local_cache_loss("sqrzl-engine-oci", provider, true, true);

    // Assert
    // The helper verifies committed data after the complete local cache is lost.
}

#[test]
fn should_route_two_location_topology_through_sqrzl() {
    // Arrange
    require_sqrzl("sqrzl-two-location");
    let shared = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-two-data");
    let control = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-two-control");
    let prefix = format!("engine/two/{}/", uuid::Uuid::new_v4());

    // Act
    engine_recovers_from_sqrzl_topology_after_local_cache_loss(
        "sqrzl-two-location",
        &CloudStorageTopology::new(CloudStorageLocation::new(shared.clone(), prefix.clone()))
            .with_control(CloudStorageLocation::new(control.clone(), prefix)),
        &[shared, control],
    );

    // Assert
    // The helper exercises WAL/SST data in the shared location and lease plus
    // metadata recovery through the isolated control location.
}

#[test]
fn should_route_three_location_topology_through_sqrzl() {
    // Arrange
    require_sqrzl("sqrzl-three-location");
    let wal = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-three-wal");
    let sst = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-three-sst");
    let control = CloudProviderConfig::sqrzl_s3("midge-sqrzl-engine-three-control");
    let prefix = format!("engine/three/{}/", uuid::Uuid::new_v4());

    // Act
    engine_recovers_from_sqrzl_topology_after_local_cache_loss(
        "sqrzl-three-location",
        &CloudStorageTopology::new(CloudStorageLocation::new(wal.clone(), prefix.clone()))
            .with_sst(CloudStorageLocation::new(sst.clone(), prefix.clone()))
            .with_control(CloudStorageLocation::new(control.clone(), prefix)),
        &[wal, sst, control],
    );

    // Assert
    // The helper verifies cache-loss recovery with every object class routed
    // through its configured Sqrzl bucket.
}

#[test]
#[cfg(feature = "failpoints")]
fn should_recover_partitioned_compaction_from_sqrzl_s3_after_local_cache_loss() {
    // Arrange
    let _failpoint_guard = sqrzl_compaction_failpoint_test_lock();
    let label = "sqrzl-partitioned-compaction";
    require_sqrzl(label);
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-partitioned-compaction");
    ensure_sqrzl_namespace(&provider)
        .unwrap_or_else(|error| panic!("{label}: failed to prepare provider namespace: {error}"));

    // Act
    let result = partitioned_compaction_round_trip_over_sqrzl(label, &provider);

    // Assert
    result.expect("partitioned compaction survives Sqrzl-backed cache-loss recovery");
}

#[test]
#[cfg(feature = "failpoints")]
fn should_rollback_partition_set_after_partial_sqrzl_compaction_upload() {
    // Arrange
    let _failpoint_guard = sqrzl_compaction_failpoint_test_lock();
    let label = "sqrzl-partial-mirror-compaction";
    require_sqrzl(label);
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-partial-mirror-compaction");
    ensure_sqrzl_namespace(&provider)
        .unwrap_or_else(|error| panic!("{label}: failed to prepare provider namespace: {error}"));
    let database_prefix = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    let cache_path =
        std::env::temp_dir().join(format!("midge-provider-engine-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::remove_dir_all(&cache_path);
    let open_engine = || {
        Engine::open(
            OpenOptions::cloud(
                cache_path.clone(),
                CloudStorageLocation::new(provider.clone(), database_prefix.clone()),
            )
            .memory_budget(MemoryBudget::Bytes(16 * 1024 * 1024))
            .background_compaction(false)
            .target_sst_size_for_testing(4 * 1024)
            .build()
            .expect("build Sqrzl compaction options"),
        )
        .expect("open Sqrzl-backed engine")
    };
    let mut engine = open_engine();
    let cf = default_cf(&engine);
    // Use the real partition fixture: tiny disjoint SSTs can be promoted
    // without uploads, which would never reach the injected second part.
    seed_sqrzl_partitioned_compaction_data(label, &mut engine, &cf)
        .expect("seed multiple physical output partitions");
    let pre_failure_layout = engine
        .metrics()
        .get_storage_layout()
        .expect("pre-failure storage layout");
    let scenario = fail::FailScenario::setup();
    fail::cfg("midge::cloud::inject_fail_sst_upload", "1*off->return")
        .expect("fail the second partition upload");

    // Act: fail the second output partition's remote upload.
    let compaction_result = engine.compact_all();
    fail::remove("midge::cloud::inject_fail_sst_upload");
    scenario.teardown();

    // Assert: surface the exact error and retain the old authority.
    assert_exact_sst_upload_failure(compaction_result);
    let failed_layout = engine
        .metrics()
        .get_storage_layout()
        .expect("post-failure storage layout");
    assert!(
        failed_layout
            .levels
            .iter()
            .all(|level| level.level == 0 || level.file_count == 0),
        "no compacted output should be manifest-authoritative after a partial \
         remote mirror failure: {failed_layout:?}"
    );
    engine
        .shutdown(Duration::from_secs(10))
        .expect("shutdown after partial-mirror failure");

    // Cache-loss recovery must land on the pre-compaction remote authority,
    // never a partially mirrored replacement set.
    std::fs::remove_dir_all(&cache_path).expect("delete local cache");
    let expected_compacted_files = pre_failure_layout
        .levels
        .iter()
        .filter(|level| level.level > 0)
        .map(|level| level.file_count)
        .sum();
    verify_recovered_partition_set(open_engine(), &cache_path, expected_compacted_files);
}

#[cfg(feature = "failpoints")]
fn verify_recovered_partition_set(
    mut reopened: Engine,
    cache_path: &std::path::Path,
    expected_compacted_files: usize,
) {
    let reopened_cf = default_cf(&reopened);
    assert_sqrzl_partitioned_reads("partial-upload recovery", &reopened, &reopened_cf)
        .expect("every acknowledged partition fixture value survives");
    let reopened_layout = reopened
        .metrics()
        .get_storage_layout()
        .expect("reopened storage layout");
    assert_eq!(
        reopened_layout
            .levels
            .iter()
            .filter(|level| level.level > 0)
            .map(|level| level.file_count)
            .sum::<usize>(),
        expected_compacted_files,
        "recovered layout must match the pre-compaction, pre-failure layout"
    );
    reopened
        .shutdown(Duration::from_secs(10))
        .expect("shutdown recovered engine");
    let _ = std::fs::remove_dir_all(cache_path);
}

#[cfg(feature = "failpoints")]
const SQRZL_PARTITIONED_BATCHES: u32 = 4;
#[cfg(feature = "failpoints")]
const SQRZL_PARTITIONED_KEYS_PER_BATCH: u32 = 48;
#[cfg(feature = "failpoints")]
const SQRZL_PARTITIONED_TARGET_SST_SIZE: usize = 4 * 1024;

#[cfg(feature = "failpoints")]
static SQRZL_COMPACTION_FAILPOINT_TEST_LOCK: std::sync::OnceLock<std::sync::Mutex<()>> =
    std::sync::OnceLock::new();

#[cfg(feature = "failpoints")]
fn sqrzl_compaction_failpoint_test_lock() -> std::sync::MutexGuard<'static, ()> {
    SQRZL_COMPACTION_FAILPOINT_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(feature = "failpoints")]
fn assert_exact_sst_upload_failure(result: Result<(), MidgeError>) {
    let error = result.expect_err("partial mirror must fail compact_all");
    assert!(matches!(error, MidgeError::Internal(message)
        if message == "failpoint: cloud SST upload failed"));
}

#[cfg(feature = "failpoints")]
fn sqrzl_partitioned_compaction_indexes() -> std::ops::Range<u32> {
    0..SQRZL_PARTITIONED_BATCHES * SQRZL_PARTITIONED_KEYS_PER_BATCH
}

#[cfg(feature = "failpoints")]
fn partitioned_compaction_round_trip_over_sqrzl(
    label: &str,
    provider: &CloudProviderConfig,
) -> Result<(), String> {
    let database_prefix = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    let cache_path =
        std::env::temp_dir().join(format!("midge-provider-engine-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::remove_dir_all(&cache_path);
    let open_engine = || {
        Engine::open(
            OpenOptions::cloud(
                cache_path.clone(),
                CloudStorageLocation::new(provider.clone(), database_prefix.clone()),
            )
            // Four live input cursors and an immutable output upload must fit
            // together; a smaller fixture budget rejects the upload before
            // this test can exercise cache-loss recovery.
            .memory_budget(MemoryBudget::Bytes(16 * 1024 * 1024))
            .background_compaction(false)
            .target_sst_size_for_testing(SQRZL_PARTITIONED_TARGET_SST_SIZE)
            .build()
            .map_err(|error| format!("{label}: build Sqrzl compaction options: {error}"))?,
        )
        .map_err(|error| format!("{label}: open Sqrzl-backed engine: {error}"))
    };

    let mut engine = open_engine()?;
    let cf = default_cf(&engine);
    seed_sqrzl_partitioned_compaction_data(label, &mut engine, &cf)?;
    engine
        .compact_all()
        .map_err(|error| format!("{label}: compact_all: {error}"))?;
    assert_sqrzl_partitioned_layout(label, &engine, cf.id(), "before recovery")?;

    engine
        .shutdown(Duration::from_secs(10))
        .map_err(|error| format!("{label}: shutdown before provider recovery: {error}"))?;
    std::fs::remove_dir_all(&cache_path)
        .map_err(|error| format!("{label}: delete local cache: {error}"))?;

    let mut reopened = open_engine()?;
    let reopened_cf = default_cf(&reopened);
    assert_sqrzl_partitioned_reads(label, &reopened, &reopened_cf)?;
    assert_sqrzl_partitioned_layout(label, &reopened, reopened_cf.id(), "after recovery")?;

    reopened
        .shutdown(Duration::from_secs(10))
        .map_err(|error| format!("{label}: shutdown recovered engine: {error}"))?;
    let _ = std::fs::remove_dir_all(&cache_path);
    Ok(())
}

#[cfg(feature = "failpoints")]
fn seed_sqrzl_partitioned_compaction_data(
    label: &str,
    engine: &mut Engine,
    cf: &ColumnFamilyHandle,
) -> Result<(), String> {
    for batch in 0..SQRZL_PARTITIONED_BATCHES {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .map_err(|error| format!("{label}: begin write tx: {error}"))?;
        for offset in 0..SQRZL_PARTITIONED_KEYS_PER_BATCH {
            let index = batch * SQRZL_PARTITIONED_KEYS_PER_BATCH + offset;
            tx.put(
                format!("sqrzl-partitioned-{index:04}").into_bytes(),
                sqrzl_partitioned_compaction_value(index),
                None,
            )
            .map_err(|error| format!("{label}: put: {error}"))?;
        }
        // The shared upper key makes every source range overlap, requiring a
        // physical merge instead of promoting existing disjoint SST names.
        tx.put(
            b"sqrzl-partitioned/overlap".to_vec(),
            b"shared".to_vec(),
            None,
        )
        .map_err(|error| format!("{label}: put overlapping source key: {error}"))?;
        tx.commit(WriteOptions::cloud_strict())
            .map_err(|error| format!("{label}: cloud-strict commit: {error}"))?;
        engine
            .flush_cf(cf)
            .map_err(|error| format!("{label}: force SST upload: {error}"))?;
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_sqrzl_partitioned_reads(
    label: &str,
    engine: &Engine,
    cf: &ColumnFamilyHandle,
) -> Result<(), String> {
    let read = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .map_err(|error| format!("{label}: begin read tx: {error}"))?;
    for index in sqrzl_partitioned_compaction_indexes() {
        let key = format!("sqrzl-partitioned-{index:04}");
        let value = read
            .get(key.as_bytes())
            .map_err(|error| format!("{label}: read {key}: {error}"))?;
        if value.as_deref() != Some(sqrzl_partitioned_compaction_value(index).as_slice()) {
            return Err(format!(
                "{label}: unexpected value for {key} after recovery"
            ));
        }
    }
    if read
        .get(b"sqrzl-partitioned/overlap")
        .map_err(|error| format!("{label}: read overlapping source key: {error}"))?
        .as_deref()
        != Some(b"shared".as_slice())
    {
        return Err(format!(
            "{label}: lost overlapping source key after recovery"
        ));
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_sqrzl_partitioned_layout(
    label: &str,
    engine: &Engine,
    cf_id: cntryl_midge::ColumnFamilyId,
    when: &str,
) -> Result<(), String> {
    let layout = engine
        .metrics()
        .get_storage_layout()
        .map_err(|error| format!("{label}: storage layout {when}: {error}"))?;
    let output_names: Vec<_> = layout
        .levels
        .iter()
        .flat_map(|level| level.files.iter())
        .filter(|file| file.cf_id == cf_id && file.level > 0)
        .map(|file| file.name.as_str())
        .collect();
    if output_names.len() <= 1 {
        return Err(format!(
            "{label}: small target must produce multiple manifest outputs {when}: {output_names:?}"
        ));
    }
    let unique_names: std::collections::HashSet<_> = output_names.iter().copied().collect();
    if unique_names.len() != output_names.len() {
        return Err(format!(
            "{label}: duplicate output partition names {when}: {output_names:?}"
        ));
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn sqrzl_partitioned_compaction_value(index: u32) -> Vec<u8> {
    (0..512)
        .map(|offset| {
            u8::try_from((index.wrapping_mul(31) + offset * 17) % 251)
                .expect("generated byte fits u8")
        })
        .collect()
}

#[test]
fn should_recover_engine_from_real_s3_after_local_cache_loss_if_configured() {
    // Arrange
    let Some(provider) = configured_real_s3_provider() else {
        return;
    };

    // Act
    engine_recovers_from_provider_after_local_cache_loss("real-s3-engine", provider, false, true);

    // Assert
    // The helper performs the provider-backed recovery assertions.
}

fn real_cloud_engine_options(
    cache_path: PathBuf,
    provider: CloudProviderConfig,
    database_prefix: String,
) -> OpenOptions {
    OpenOptions::cloud(
        cache_path,
        CloudStorageLocation::new(provider, database_prefix),
    )
    .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
    .build()
    .expect("build provider engine options")
}

fn engine_recovers_from_provider_after_local_cache_loss(
    label: &str,
    provider: CloudProviderConfig,
    prepare_namespace: bool,
    exercise_cloud_data: bool,
) {
    if prepare_namespace {
        require_sqrzl(label);
    }

    if prepare_namespace {
        ensure_sqrzl_namespace(&provider).unwrap_or_else(|error| {
            panic!("{label}: failed to prepare provider namespace: {error}");
        });
    }

    let database_prefix = format!("engine/{label}/{}/", uuid::Uuid::new_v4());
    if prepare_namespace {
        // Namespace creation is administrative setup; lease and database
        // objects must start absent so the engine exercises provider-shaped
        // first-create semantics itself.
    }
    let cache_path =
        std::env::temp_dir().join(format!("midge-provider-engine-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::remove_dir_all(&cache_path);

    let opts = real_cloud_engine_options(
        cache_path.clone(),
        provider.clone(),
        database_prefix.clone(),
    );
    let mut engine = Engine::open(opts).expect("open provider-backed engine");
    if exercise_cloud_data {
        let default_handle = default_cf(&engine);
        let mut tx = engine
            .begin_tx(default_handle.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(
            b"engine-provider-key".to_vec(),
            b"engine-provider-value".to_vec(),
            None,
        )
        .expect("put value");
        tx.commit(WriteOptions::cloud_strict())
            .expect("cloud-strict commit");
        engine.flush_cf(&default_handle).expect("force SST upload");
    }
    engine
        .shutdown(Duration::from_secs(10))
        .expect("shutdown before provider recovery");

    std::fs::remove_dir_all(&cache_path).expect("delete local cache");

    let mut reopened = Engine::open(real_cloud_engine_options(
        cache_path.clone(),
        provider,
        database_prefix,
    ))
    .expect("reopen from provider");
    let reopened_cf = default_cf(&reopened);
    if exercise_cloud_data {
        let read_tx = reopened
            .begin_tx(reopened_cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        let value = read_tx.get(b"engine-provider-key").expect("read value");
        assert_eq!(value, Some(Bytes::from_static(b"engine-provider-value")));
    }
    reopened
        .shutdown(Duration::from_secs(10))
        .expect("shutdown recovered engine");
    let _ = std::fs::remove_dir_all(&cache_path);
}

fn engine_recovers_from_sqrzl_topology_after_local_cache_loss(
    label: &str,
    topology: &CloudStorageTopology,
    providers: &[CloudProviderConfig],
) {
    for provider in providers {
        ensure_sqrzl_namespace(provider).unwrap_or_else(|error| {
            panic!("{label}: failed to prepare provider namespace: {error}");
        });
    }

    let cache_path =
        std::env::temp_dir().join(format!("midge-provider-engine-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::remove_dir_all(&cache_path);
    let options = || {
        OpenOptions::cloud_multi(cache_path.clone(), (*topology).clone())
            .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
            .build()
            .expect("build provider engine options")
    };
    let mut engine = Engine::open(options()).expect("open provider-backed engine");
    let default_handle = default_cf(&engine);
    let mut tx = engine
        .begin_tx(default_handle.id(), TransactionMode::ReadWrite)
        .expect("begin write tx");
    tx.put(
        b"engine-provider-key".to_vec(),
        b"engine-provider-value".to_vec(),
        None,
    )
    .expect("put value");
    tx.commit(WriteOptions::cloud_strict())
        .expect("cloud-strict commit");
    engine.flush_cf(&default_handle).expect("force SST upload");
    engine
        .shutdown(Duration::from_secs(10))
        .expect("shutdown before provider recovery");

    std::fs::remove_dir_all(&cache_path).expect("delete local cache");
    let mut reopened = Engine::open(options()).expect("reopen from provider");
    let reopened_cf = default_cf(&reopened);
    let read_tx = reopened
        .begin_tx(reopened_cf.id(), TransactionMode::ReadOnly)
        .expect("begin read tx");
    assert_eq!(
        read_tx.get(b"engine-provider-key").expect("read value"),
        Some(Bytes::from_static(b"engine-provider-value"))
    );
    drop(read_tx);
    reopened
        .shutdown(Duration::from_secs(10))
        .expect("shutdown recovered engine");
    let _ = std::fs::remove_dir_all(&cache_path);
}

fn default_cf(engine: &Engine) -> ColumnFamilyHandle {
    engine
        .get_column_family("default")
        .expect("default column family")
}

fn ensure_sqrzl_namespace(provider: &CloudProviderConfig) -> Result<(), String> {
    match provider {
        CloudProviderConfig::AwsS3(_) => Ok(()),
        CloudProviderConfig::S3Compatible(config) => ensure_sqrzl_s3_bucket(config.bucket()),
        CloudProviderConfig::Gcs(config) => ensure_sqrzl_gcs_bucket(config.bucket()),
        CloudProviderConfig::AzureBlob(config) => ensure_sqrzl_azure_container(config.container()),
        CloudProviderConfig::OciObjectStorage(config) => ensure_sqrzl_s3_bucket(config.bucket()),
    }
}

fn configured_real_s3_provider() -> Option<CloudProviderConfig> {
    let settings = configured_real_s3_settings()?;
    Some(
        CloudProviderConfig::s3_compatible(
            settings.bucket,
            settings.region,
            settings.endpoint,
            settings.access_key,
            settings.secret_key,
        )
        .with_path_style(settings.path_style)
        .expect("real S3 path-style override"),
    )
}

use cntryl_midge_storage::test_support::sqrzl::{self, *};
