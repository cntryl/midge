use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions,
    TransactionMode, WriteOptions,
};
use cntryl_midge_core::OperationDeadline;
use cntryl_midge_storage::{
    cloud::{BlockingCloud, CloudStorage},
    object_store::{Schedule, SimulatedObjectStore},
};
use std::{path::Path, sync::Arc, time::Duration};

const TIMEOUT: Duration = Duration::from_secs(20);
const PREFIX: &str = "backup-test";

fn options(path: &Path, store: &SimulatedObjectStore) -> MidgeResult<OpenOptions> {
    OpenOptions::cloud(
        path,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            PREFIX,
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .background_compaction_for_testing(false)
    .build()
}

fn restored_provider_copy(cache: &Path) -> MidgeResult<SimulatedObjectStore> {
    let source = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    let mut engine = Engine::open(options(cache, &source)?)?;
    let family = engine.get_column_family("default").expect("default family");
    for key in [b"table", b"later"] {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), b"committed".to_vec(), None)?;
        tx.commit(WriteOptions::strict())?;
        if key == b"table" {
            engine.flush_cf(&family)?;
        }
    }
    engine.shutdown(TIMEOUT)?;
    let image = source.image();
    let restored = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    let cloud = CloudStorage::new(Arc::new(restored.process()), String::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let io = BlockingCloud::new(&cloud, &deadline);
    // Reassign each restored object version above the original watermark.
    for (key, bytes) in image.objects {
        io.put_with_headers(&key, bytes, Vec::new())?;
    }
    Ok(restored)
}

#[test]
fn should_recover_a_provider_restore_when_object_versions_differ() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let restored = restored_provider_copy(&directory.path().join("original"))?;
    let target = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    let source_options = options(&directory.path().join("restored"), &restored)?;
    let target_options = options(&directory.path().join("target"), &target)?;
    let before = restored.image();

    // Act
    let ordinary_open = Engine::open(source_options.clone());
    Engine::restore_provider_backup(&source_options, &target_options, TIMEOUT)?;
    let mut recovered = Engine::open(target_options)?;
    let family = recovered
        .get_column_family("default")
        .expect("default family");
    let tx = recovered.begin_tx(family.id(), TransactionMode::ReadOnly)?;

    // Assert
    assert!(matches!(ordinary_open, Err(MidgeError::Corruption(_))));
    assert_eq!(restored.image().objects, before.objects);
    for key in [b"table", b"later"] {
        assert_eq!(tx.get(key)?.as_deref(), Some(b"committed".as_slice()));
    }
    drop(tx);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_leave_the_target_unpublished_when_a_provider_restore_changes_a_table() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let restored = restored_provider_copy(&directory.path().join("original"))?;
    let cloud = CloudStorage::new(Arc::new(restored.process()), String::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let key = restored
        .keys()
        .into_iter()
        .find(|key| key.starts_with("backup-test/sst/"))
        .expect("restored table");
    let mut bytes = restored.object(&key).expect("table bytes");
    bytes[0] ^= 1;
    BlockingCloud::new(&cloud, &deadline).put_with_headers(&key, bytes, Vec::new())?;
    let target = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    let source_options = options(&directory.path().join("restored"), &restored)?;
    let target_options = options(&directory.path().join("target"), &target)?;
    let before = restored.image();

    // Act
    let result = Engine::restore_provider_backup(&source_options, &target_options, TIMEOUT);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert!(target
        .object("backup-test/midge_primary_lease.json")
        .is_none());
    assert!(Engine::open(target_options).is_err());
    assert_eq!(restored.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_refuse_provider_backup_recovery_when_the_source_has_a_live_writer() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    let target = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    let source_options = options(&directory.path().join("source"), &source)?;
    let target_options = options(&directory.path().join("target"), &target)?;
    let mut engine = Engine::open(source_options.clone())?;

    // Act
    let result = Engine::restore_provider_backup(&source_options, &target_options, TIMEOUT);

    // Assert
    assert!(matches!(result, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(target.keys(), [] as [String; 0]);
    engine.shutdown(TIMEOUT)
}
