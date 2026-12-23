use super::*;
use cntryl_midge_durability::lease::PrimaryLease;
use cntryl_midge_storage::cloud::{
    CloudBackend, CloudCallback, CloudEvent, CloudOutcome, CloudRequestOptions, MockCloudBackend,
};
use cntryl_midge_storage::cloud::{CloudReadCapability, CloudWriteCapability};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[test]
fn should_validate_family_identities_with_near_linear_mirror_work() -> MidgeResult<()> {
    // Arrange
    let (small_count, large_count) = (1_000, 10_000);

    // Act: mirror both sizes through the exact provider CAS path.
    let small = unchanged_family_mirror_work(small_count)?;
    let large = unchanged_family_mirror_work(large_count)?;

    // Assert
    assert!(small >= 1_000);
    assert!(
        large <= small * 12,
        "family identity work: {small} to {large}"
    );
    Ok(())
}

fn unchanged_family_mirror_work(families: u32) -> MidgeResult<usize> {
    use cntryl_midge_durability::lease::{CloudLeaseConfig, CloudStorageLease};

    let directory = tempfile::tempdir()?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())?;
    let cloud = Arc::new(CloudStorage::new(
        Arc::new(MockCloudBackend::new()),
        "family-identities".into(),
    ));
    // Nothing renews this lease, so it has to outlast a slow machine.
    let lease = Arc::new(
        CloudStorageLease::new_provider_backed_with_clock_skew_tolerance_and_ttl(
            CloudLeaseConfig {
                bucket: "test".into(),
                prefix: "family-identities".into(),
            },
            Arc::clone(&cloud),
            Duration::from_secs(1),
            Duration::from_mins(30),
            cntryl_midge_durability::lease::LeaseClock::default(),
        ),
    );
    let _guard = Arc::clone(&lease).try_acquire()?;
    let store = lease.get_leader_store().expect("provider lease store");
    let lock = crate::runtime::MetadataPublicationLock::default();
    let holder = lease.holder_id();
    let budget = Duration::from_mins(2);
    let mirror = || {
        mirror_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &cloud,
                fs: fs.as_ref(),
                publication_lock: &lock,
                lock_wait_budget: budget,
                deadline: &OperationDeadline::from_budget(budget),
                authority: CloudMetadataMirrorAuthority {
                    store: store.as_ref(),
                    holder_id: &holder,
                    writer_epoch: lease.epoch(),
                },
            },
            |_| Ok(()),
        )
    };
    let mut manifest = family_manifest(families)?;
    ManifestPersistence::save_with_fs(&fs, &manifest).map_err(MidgeError::Internal)?;
    mirror()?;
    let committed = store.read_committed_metadata(budget)?;
    FAMILY_ID_WORK.set(0);
    mirror()?;
    let work = FAMILY_ID_WORK.get();
    assert_eq!(store.read_committed_metadata(budget)?, committed);

    manifest.column_families[0].name = "altered-dropped-family".into();
    ManifestPersistence::save_with_fs(&fs, &manifest).map_err(MidgeError::Internal)?;
    assert!(matches!(mirror(), Err(MidgeError::Fenced(_))));
    manifest.column_families[1].created_at += 1;
    manifest.column_families[0].name = "family-1".into();
    ManifestPersistence::save_with_fs(&fs, &manifest).map_err(MidgeError::Internal)?;
    assert!(matches!(mirror(), Err(MidgeError::Fenced(_))));
    ManifestPersistence::save_with_fs(&fs, &family_manifest(families - 1)?)
        .map_err(MidgeError::Internal)?;
    assert!(matches!(mirror(), Err(MidgeError::Fenced(_))));
    assert_eq!(store.read_committed_metadata(budget)?, committed);
    Ok(work)
}

fn family_manifest(families: u32) -> MidgeResult<Manifest> {
    use cntryl_midge_durability::metadata::ManifestEdit;

    let mut manifest = Manifest::default();
    let create = (1..=families).map(|id| ManifestEdit::CreateColumnFamily {
        id: id * 3,
        name: format!("family-{id}"),
        created_at: u64::from(id),
    });
    let drop = (1..=families)
        .step_by(2)
        .map(|id| ManifestEdit::DropColumnFamilyAt {
            id: id * 3,
            drop_sequence: 1,
            dropped_sst_names: Vec::new(),
        });
    manifest.apply_edit(&ManifestEdit::Batch(create.chain(drop).collect()))?;
    Ok(manifest)
}

type RequestHeaders = Vec<(String, String)>;
type PutRequest = (String, RequestHeaders);
type PutRequestHistory = std::sync::Mutex<Vec<PutRequest>>;

struct ReceiptBackend {
    inner: MockCloudBackend,
    reads: AtomicUsize,
    writes: AtomicUsize,
    generations: std::sync::Mutex<HashMap<String, u64>>,
    put_requests: PutRequestHistory,
}

impl CloudReadCapability for ReceiptBackend {
    fn submit_get(&self, key: &str, callback: CloudCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_get(key, callback);
    }
    fn submit_get_with_metadata(&self, key: &str, callback: CloudCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_get_with_metadata(key, callback);
    }
    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: cntryl_midge_storage::StorageObjectMetadata,
        timeout: std::time::Duration,
        callback: CloudCallback,
    ) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner
            .submit_get_range_with_identity(key, start, end, expected, timeout, callback);
    }
    fn submit_get_range(&self, key: &str, start: u64, end: Option<u64>, callback: CloudCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_get_range(key, start, end, callback);
    }
}

impl CloudWriteCapability for ReceiptBackend {
    fn submit_put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.put_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((key.to_string(), headers.clone()));
        let (tx, rx) = std::sync::mpsc::channel();
        self.inner.submit_put(key, bytes, headers, tx);
        let event = rx.recv().expect("mock PUT completion");
        match event {
            CloudEvent::Put {
                result: CloudOutcome::Ok(()),
                ..
            } => {
                let mut generations = self
                    .generations
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let generation = generations.entry(key.to_string()).or_default();
                *generation = generation.saturating_add(1);
                let _ = callback.send(CloudEvent::Put {
                    key: key.into(),
                    result: CloudOutcome::Ok(()),
                });
            }
            event => {
                let _ = callback.send(event);
            }
        }
    }
    fn write_with_receipt(
        &self,
        key: &str,
        bytes: Vec<u8>,
        options: CloudRequestOptions,
        callback: CloudCallback,
    ) {
        let (tx, rx) = std::sync::mpsc::channel();
        self.submit_put(key, bytes.clone(), options.headers_with_deadline(), tx);
        match rx.recv().expect("mock PUT completion") {
            CloudEvent::Put {
                result: CloudOutcome::Ok(()),
                ..
            } => {
                let generations = self
                    .generations
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let generation = generations
                    .get(key)
                    .copied()
                    .expect("successful mock PUT has a generation");
                let _ = callback.send(CloudEvent::PutReceipt {
                    key: key.into(),
                    result: CloudOutcome::Ok(Some(cntryl_midge_storage::StorageWriteReceipt {
                        metadata: cntryl_midge_storage::StorageObjectMetadata {
                            size: bytes.len() as u64,
                            etag: format!("mock-gen-{generation}"),
                            generation: None,
                        },
                        content_crc32c: crc32c::crc32c(&bytes),
                    })),
                });
            }
            event => {
                let _ = callback.send(event);
            }
        }
    }
}
impl cntryl_midge_storage::cloud::CloudDeleteCapability for ReceiptBackend {
    fn submit_delete(&self, key: &str, headers: Vec<(String, String)>, callback: CloudCallback) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_delete(key, headers, callback);
    }
}
impl cntryl_midge_storage::cloud::CloudListCapability for ReceiptBackend {
    fn submit_list(&self, prefix: &str, callback: CloudCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_list(prefix, callback);
    }
}
impl cntryl_midge_storage::cloud::CloudHeadCapability for ReceiptBackend {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_head(key, callback);
    }
}
impl CloudBackend for ReceiptBackend {}

fn assert_metadata_publication_request_history(backend: &ReceiptBackend) {
    assert_eq!(backend.writes.load(Ordering::Relaxed), 2);
    assert_eq!(backend.reads.load(Ordering::Relaxed), 0);
    let put_requests = backend
        .put_requests
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(put_requests.len(), 2);
    let edit_put = put_requests
        .iter()
        .find(|(key, _)| key.starts_with("metadata-cache/manifest/"))
        .expect("one immutable manifest edit PUT");
    assert!(edit_put
        .1
        .iter()
        .any(|(name, value)| { name.eq_ignore_ascii_case("if-none-match") && value == "*" }));
    let pointer_cas = put_requests
        .iter()
        .find(|(key, _)| key == "metadata-cache/metadata/committed-pointer.v1")
        .expect("one committed-pointer CAS");
    assert!(pointer_cas.1.iter().any(|(name, _)| {
        name.eq_ignore_ascii_case("if-match")
            || name.eq_ignore_ascii_case("x-goog-if-generation-match")
    }));
    assert!(
        backend.inner.get_downloads().is_empty(),
        "mock transport observed unexpected GETs: {:?}",
        backend.inner.get_downloads()
    );
    assert!(
        backend.inner.get_range_downloads().is_empty(),
        "mock transport observed unexpected range GETs: {:?}",
        backend.inner.get_range_downloads()
    );
}

#[test]
fn should_bound_changed_metadata_publication_to_two_requests_when_receipts_are_cached() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let backend = Arc::new(ReceiptBackend {
        inner: MockCloudBackend::new(),
        reads: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        generations: std::sync::Mutex::new(HashMap::new()),
        put_requests: std::sync::Mutex::new(Vec::new()),
    });
    let cloud = Arc::new(CloudStorage::new(backend.clone(), "metadata-cache".into()));
    let lease = Arc::new(
        cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
            cntryl_midge_durability::lease::CloudLeaseConfig {
                bucket: "midge".into(),
                prefix: "metadata-cache".into(),
            },
            directory.path().to_path_buf(),
            Arc::clone(&cloud),
        ),
    );
    let _guard = Arc::clone(&lease).try_acquire().unwrap();
    let store = lease.get_leader_store().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())
        .unwrap();
    ManifestPersistence::save_with_fs(&fs, &Manifest::default()).unwrap();
    let lock = crate::runtime::MetadataPublicationLock::default();
    let mirror = || {
        mirror_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &cloud,
                fs: fs.as_ref(),
                publication_lock: &lock,
                lock_wait_budget: std::time::Duration::from_secs(5),
                deadline: &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
                authority: CloudMetadataMirrorAuthority {
                    store: store.as_ref(),
                    holder_id: &lease.holder_id(),
                    writer_epoch: lease.epoch(),
                },
            },
            |_| Ok(()),
        )
    };
    mirror().unwrap();
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_with_fs(
        &fs,
        &[
            cntryl_midge_durability::metadata::intent::IntentLogEntry::SeqnoAllocated {
                seqno: 11,
                cf_id: 0,
            },
        ],
    )
    .unwrap();
    backend.inner.clear_history();
    backend.reads.store(0, Ordering::Relaxed);
    backend.writes.store(0, Ordering::Relaxed);
    backend
        .put_requests
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();

    // Act
    mirror().unwrap();

    // Assert: count provider calls, then independently read the selected chain.
    assert_metadata_publication_request_history(&backend);
    let CloudMetadataHead::Committed(generation) = store
        .read_committed_metadata(std::time::Duration::from_secs(5))
        .unwrap()
    else {
        panic!("committed metadata")
    };
    let bodies = read_committed_metadata_bodies_within(
        &cloud,
        &generation,
        &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
    )
    .unwrap();
    assert_eq!(
        bodies[files::INTENT_LOG],
        cntryl_midge_core::io::read_all(fs.as_ref(), &FsPath::new(files::INTENT_LOG)).unwrap()
    );
}
