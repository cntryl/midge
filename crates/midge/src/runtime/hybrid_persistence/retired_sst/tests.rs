use super::*;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage, MockCloudBackend};
use cntryl_midge_storage::HybridStorage;
use std::sync::Arc;
use std::time::Duration;

struct Fixture {
    backend: Arc<MockCloudBackend>,
    cloud: Arc<CloudStorage>,
    storage: Arc<HybridStorage>,
    original: FileMeta,
    key: String,
}

impl Fixture {
    fn new(bytes: &[u8]) -> Self {
        let backend = Arc::new(MockCloudBackend::new());
        let cloud = Arc::new(CloudStorage::new(backend.clone(), "retired".into()));
        let storage = Arc::new(HybridStorage::with_policy(
            cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        let original = FileMeta {
            name: cntryl_midge_core::cloud_layout::file_name(0, 1, 7),
            cf_id: 0,
            level: 1,
            sst_seq: 7,
            size_bytes: bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(bytes)),
            ..FileMeta::default()
        };
        let key = cntryl_midge_core::cloud_layout::object_key(&original.name);
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        BlockingCloud::new(&cloud, &deadline)
            .put_with_headers(&key, bytes.to_vec(), Vec::new())
            .unwrap();
        Self {
            backend,
            cloud,
            storage,
            original,
            key,
        }
    }

    /// Both steps of a deletion, as the delete worker runs them.
    fn delete(&self, file: &FileMeta) -> MidgeResult<()> {
        let storage = CloudPersistence::new(self.storage.clone());
        let mut read_back = RetiredSstReadBack::default();
        match storage.verify_retired_sst_object(file, &mut read_back, || false)? {
            Some(verified) => storage.delete_verified_retired_sst(&verified),
            None => Ok(()),
        }
    }

    fn body(&self) -> Option<Vec<u8>> {
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        BlockingCloud::new(&self.cloud, &deadline)
            .get_optional(&self.key)
            .unwrap()
    }
}

#[test]
fn should_delete_original_bytes_when_every_bounded_read_matches_retired_identity() {
    // Arrange
    let fixture = Fixture::new(&vec![0x41; usize::try_from(READ_CHUNK).unwrap() * 2 + 7]);
    fixture.backend.clear_history();

    // Act
    fixture.delete(&fixture.original).unwrap();

    // Assert
    assert!(fixture.body().is_none());
    assert_eq!(fixture.backend.get_range_downloads().len(), 3);
}

#[test]
fn should_retain_equal_length_replacement_when_original_checksum_differs() {
    // Arrange
    let fixture = Fixture::new(b"original");
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    BlockingCloud::new(&fixture.cloud, &deadline)
        .put_with_headers(&fixture.key, b"replaced".to_vec(), Vec::new())
        .unwrap();

    // Act
    let result = fixture.delete(&fixture.original);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(fixture.body().unwrap(), b"replaced");
}

#[test]
fn should_retain_remote_bytes_when_original_delete_proof_has_no_checksum() {
    // Arrange
    let fixture = Fixture::new(b"original");
    let mut unknown = fixture.original.clone();
    unknown.content_crc32c = None;

    // Act
    let result = fixture.delete(&unknown);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(fixture.body().unwrap(), b"original");
}

#[test]
fn should_retain_original_identity_when_final_writer_validation_fails() {
    // Arrange
    let fixture = Fixture::new(b"original");
    fixture
        .storage
        .configure_write_authority(Arc::new(|| {
            Err(MidgeError::Fenced("successor owns the lease".into()))
        }))
        .unwrap();

    // Act
    let result = fixture.delete(&fixture.original);

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert_eq!(fixture.body().unwrap(), b"original");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_replacement_when_identity_changes_after_original_checksum_read() {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    // Arrange
    let fixture = Fixture::new(b"original");
    let cloud = Arc::clone(&fixture.cloud);
    let key = fixture.key.clone();
    fail::cfg_callback("midge::cloud::before_compaction_orphan_delete", move || {
        BlockingCloud::new(
            &cloud,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )
        .put_with_headers(&key, b"replaced".to_vec(), Vec::new())
        .unwrap();
    })
    .unwrap();

    // Act
    let result = fixture.delete(&fixture.original);

    // Assert: the final condition rejects the newer identity, although the
    // previously streamed bytes matched the original proof completely.
    assert!(result.is_err());
    assert_eq!(fixture.body().unwrap(), b"replaced");
}

/// Three chunks, of which the first attempt reads only one.
fn fixture_with_unfinished_read_back() -> (Fixture, CloudPersistence, RetiredSstReadBack) {
    let fixture = Fixture::new(&vec![0x41; usize::try_from(READ_CHUNK).unwrap() * 2 + 7]);
    fixture.backend.clear_history();
    let storage = CloudPersistence::new(fixture.storage.clone());
    let mut read_back = RetiredSstReadBack::default();
    let asked = std::cell::Cell::new(0);
    let stopped = storage.verify_retired_sst_object(&fixture.original, &mut read_back, || {
        asked.set(asked.get() + 1);
        // Before the HEAD, the first read and the second read.
        asked.get() == 3
    });
    assert!(matches!(stopped, Err(MidgeError::Busy(_))), "{stopped:?}");
    assert_eq!(fixture.backend.get_range_downloads().len(), 1);
    (fixture, storage, read_back)
}

#[test]
fn should_continue_the_read_back_when_an_earlier_attempt_stopped() {
    // Arrange
    let (fixture, storage, mut read_back) = fixture_with_unfinished_read_back();

    // Act
    let verified = storage
        .verify_retired_sst_object(&fixture.original, &mut read_back, || false)
        .unwrap()
        .expect("the object still exists");
    storage.delete_verified_retired_sst(&verified).unwrap();

    // Assert: no chunk was read twice.
    assert_eq!(fixture.backend.get_range_downloads().len(), 3);
    assert!(fixture.body().is_none());
}

#[test]
fn should_read_every_byte_again_when_the_object_changed_between_attempts() {
    // Arrange: the replacement differs only where the first attempt has read.
    let (fixture, storage, mut read_back) = fixture_with_unfinished_read_back();
    let mut replacement = fixture.body().unwrap();
    replacement[0] = 0x42;
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    BlockingCloud::new(&fixture.cloud, &deadline)
        .put_with_headers(&fixture.key, replacement.clone(), Vec::new())
        .unwrap();

    // Act
    let result = storage.verify_retired_sst_object(&fixture.original, &mut read_back, || false);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert_eq!(fixture.body().unwrap(), replacement);
}
