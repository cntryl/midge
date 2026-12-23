//! Corrupt bytes and changing identity must both fail admitted publication.

use super::*;
use crate::cloud::{CloudBackend, CloudCallback, CloudEvent, CloudStorage, MockCloudBackend};
use crate::cloud::{CloudHeadCapability, CloudReadCapability, CloudWriteCapability};
use crate::{StorageBackend, StorageFileUpload};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Publish the file named `source` in `directory` through a host root.
fn publish_source(
    storage: &HybridStorage,
    key: &str,
    directory: &std::path::Path,
    bytes: &[u8],
    budget: &ResourceBudget,
) -> MidgeResult<super::super::GuardedObjectProof> {
    let fs = cntryl_midge_core::io::RealFs::new(directory).map_err(FsError::into_midge)?;
    storage.publish_immutable_file(
        ImmutableFileSource {
            key,
            fs: &fs,
            path: &FsPath::new("source"),
            size: bytes.len() as u64,
            checksum: crc32c::crc32c(bytes),
        },
        budget,
    )
}

/// Wait for `budget` to hold `bytes`, then require it. A completion thread
/// returns the charge for its stack just after it delivers its event.
#[track_caller]
fn assert_settles_at(budget: &ResourceBudget, bytes: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while budget.used() != bytes && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(budget.used(), bytes);
}

#[test]
fn should_reject_same_length_source_corruption_before_immutable_upload() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let expected = b"expected";
    std::fs::write(directory.path().join("source"), b"modified")?;
    let backend = Arc::new(MockCloudBackend::new());
    let storage = HybridStorage::with_policy(
        Arc::new(CloudStorage::new(backend.clone(), String::new())),
        crate::hybrid::policy::StorageBudgetPolicy::default(),
    );
    let budget = ResourceBudget::new(2 * 1024 * 1024);

    // Act
    let result = publish_source(
        &storage,
        "sst/corrupt-source",
        directory.path(),
        expected,
        &budget,
    );

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(backend.get_uploads(), [] as [(String, u64); 0]);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_replacement_when_unpublished_output_cleanup_consumes_original_guard(
) -> MidgeResult<()> {
    // Arrange: publication returns the actual provider identity for this body.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let bytes = b"original unpublished output";
    std::fs::write(directory.path().join("source"), bytes)?;
    let backend = Arc::new(MockCloudBackend::new());
    let cloud: Arc<dyn StorageBackend> =
        Arc::new(CloudStorage::new(backend.clone(), String::new()));
    let storage =
        HybridStorage::with_policy(cloud, crate::hybrid::policy::StorageBudgetPolicy::default());
    let budget = ResourceBudget::new(2 * 1024 * 1024);
    let key = "sst/unpublished-output";
    let proof = publish_source(&storage, key, directory.path(), bytes, &budget)?;
    let replacement_backend = Arc::clone(&backend);
    fail::cfg_callback("midge::cloud::before_compaction_orphan_delete", move || {
        let (tx, rx) = mpsc::channel();
        replacement_backend.submit_put(key, b"replacement".to_vec(), Vec::new(), tx);
        assert!(matches!(
            rx.recv().unwrap(),
            CloudEvent::Put { result: Ok(()), .. }
        ));
    })
    .unwrap();

    // Act: replacement occurs after the failed task has retained its proof.
    let result = storage.delete_unpublished_object_within(
        &proof,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    );
    let (tx, rx) = mpsc::channel();
    backend.submit_get(key, tx);

    // Assert: only the old identity was authorized, and the new bytes survive.
    assert!(result.is_err());
    assert!(matches!(
        rx.recv().unwrap(),
        CloudEvent::Get { result: Ok(body), .. } if body == b"replacement"
    ));
    // The completion adapter releases its reservation after forwarding the
    // callback, so the receiver can observe completion before the thread exits.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while budget.used() != 0 && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_leave_three_quarters_of_maintenance_pool_for_live_compaction_inputs() {
    // Arrange: the mock bounds no copies of its own.
    let storage = HybridStorage::with_policy(
        Arc::new(CloudStorage::with_mock()),
        crate::hybrid::policy::StorageBudgetPolicy::default(),
    );
    let pool = 32 * 1024 * 1024;
    let variable = pool - FIXED_WORKSPACE;
    let copies = 1 + crate::CONSERVATIVE_WRITE_PAYLOAD_COPIES;

    // Act
    let partition = storage.immutable_file_partition_target(pool);

    // Assert
    assert_eq!(partition, variable / (copies * 4));
    assert!(partition * copies <= variable / 4);
}

struct ChangingReadback {
    inner: MockCloudBackend,
    bytes: Vec<u8>,
    replace_identity: bool,
    injected: AtomicBool,
}

impl crate::cloud::CloudReadCapability for ChangingReadback {
    crate::cloud::unsupported_cloud_backend!(submit_get, submit_get_with_metadata);

    fn submit_get_range(
        &self,
        _key: &str,
        _start: u64,
        _end: Option<u64>,
        _callback: CloudCallback,
    ) {
        unreachable!("publication requires pinned ranges")
    }

    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: StorageObjectMetadata,
        timeout: Duration,
        callback: CloudCallback,
    ) {
        let (tx, rx) = mpsc::channel();
        self.inner
            .submit_get_range_with_identity(key, start, end, expected, timeout, tx);
        let mut event = rx.recv().unwrap();
        if !self.injected.swap(true, Ordering::AcqRel) {
            if self.replace_identity {
                let (tx, rx) = mpsc::channel();
                self.inner
                    .submit_put(key, self.bytes.clone(), Vec::new(), tx);
                rx.recv().unwrap();
            } else if let CloudEvent::GetRange {
                result: Ok(bytes), ..
            } = &mut event
            {
                bytes[0] ^= 1;
            }
        }
        callback.send(event).unwrap();
    }
}

impl crate::cloud::CloudWriteCapability for ChangingReadback {
    fn submit_put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        self.inner.submit_put(key, bytes, headers, callback);
    }
}

impl crate::cloud::CloudDeleteCapability for ChangingReadback {
    crate::cloud::unsupported_cloud_backend!(submit_delete);
}

impl crate::cloud::CloudListCapability for ChangingReadback {
    crate::cloud::unsupported_cloud_backend!(submit_list);
}

impl crate::cloud::CloudHeadCapability for ChangingReadback {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        self.inner.submit_head(key, callback);
    }
}

impl CloudBackend for ChangingReadback {}

#[test]
fn should_reject_admitted_publication_when_readback_bytes_or_identity_changes() -> MidgeResult<()> {
    for (replace_identity, kib) in [(false, 32), (false, 130), (true, 32), (true, 130)] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("source");
        let bytes = vec![7; kib * 1024];
        std::fs::write(&path, &bytes)?;
        let backend = Arc::new(ChangingReadback {
            inner: MockCloudBackend::new(),
            bytes: bytes.clone(),
            replace_identity,
            injected: AtomicBool::new(false),
        });
        let storage = HybridStorage::with_policy(
            Arc::new(CloudStorage::new(backend.clone(), String::new())),
            crate::hybrid::policy::StorageBudgetPolicy::default(),
        );
        storage.enable_ephemeral_sst_cache(1024 * 1024);
        let budget = ResourceBudget::new(2 * 1024 * 1024);

        // Act
        let result = publish_source(&storage, "sst/object", directory.path(), &bytes, &budget);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while budget.used() != 0 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }

        // Assert
        assert!(
            result.is_err(),
            "changed bytes or identity cannot establish publication"
        );
        assert!(backend.injected.load(Ordering::Acquire));
        assert_eq!(std::fs::read(&path)?, bytes, "retain recoverable source");
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

struct HeldReadbackCompletion {
    event: CloudEvent,
    callback: CloudCallback,
    reservation: Option<Arc<ResourceReservation>>,
}

struct HeldReadback {
    inner: MockCloudBackend,
    pending: parking_lot::Mutex<Option<HeldReadbackCompletion>>,
}

impl crate::cloud::CloudReadCapability for HeldReadback {
    crate::cloud::unsupported_cloud_backend!(submit_get, submit_get_with_metadata);

    fn submit_get_range(
        &self,
        _key: &str,
        _start: u64,
        _end: Option<u64>,
        _callback: CloudCallback,
    ) {
        unreachable!("publication must use identity-pinned readback");
    }

    fn submit_get_range_with_reservation(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
        expected: StorageObjectMetadata,
        timeout: Duration,
        reservation: Option<Arc<ResourceReservation>>,
        callback: CloudCallback,
    ) {
        let (tx, rx) = mpsc::channel();
        self.inner.submit_get_range_with_identity(
            key,
            range.start,
            range.end,
            expected,
            timeout,
            tx,
        );
        *self.pending.lock() = Some(HeldReadbackCompletion {
            event: rx.recv().unwrap(),
            callback,
            reservation,
        });
    }
}

impl crate::cloud::CloudWriteCapability for HeldReadback {
    fn submit_put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        self.inner.submit_put(key, bytes, headers, callback);
    }
}

impl crate::cloud::CloudDeleteCapability for HeldReadback {
    crate::cloud::unsupported_cloud_backend!(submit_delete);
}

impl crate::cloud::CloudListCapability for HeldReadback {
    crate::cloud::unsupported_cloud_backend!(submit_list);
}

impl crate::cloud::CloudHeadCapability for HeldReadback {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        self.inner.submit_head(key, callback);
    }
}

impl CloudBackend for HeldReadback {}

#[test]
fn should_rollback_immutable_upload_when_any_maintenance_pool_refuses() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let bytes = b"immutable";
    std::fs::write(directory.path().join("source"), bytes)?;
    let backend = Arc::new(MockCloudBackend::new());
    let storage = HybridStorage::with_policy(
        Arc::new(CloudStorage::new(backend.clone(), String::new())),
        crate::hybrid::policy::StorageBudgetPolicy::default(),
    );
    let root = ResourceBudget::new(2 * 1024 * 1024).with_owner("live owner");
    let maintenance = root.child(root.limit());
    let worker = maintenance.child(root.limit());
    let pools = [&root, &maintenance, &worker];
    for refusing in pools {
        let _other = refusing.reserve(refusing.limit() - FIXED_WORKSPACE, "live owner")?;
        let before = pools.map(ResourceBudget::used);

        // Act
        let result = publish_source(&storage, "sst/refused", directory.path(), bytes, &worker);

        // Assert
        assert!(!ResourceBudget::is_capacity_refusal(
            result.as_ref().err().unwrap()
        ));
        let owners = root.reservation_owners();
        assert_eq!(owners.len(), 1);
        assert_eq!(owners[0].bytes, before[0]);
        assert_eq!(owners[0].name, "live owner");
        assert!(matches!(result, Err(MidgeError::ResourceLimit(reason))
            if reason.starts_with("immutable file upload and readback")));
        assert_eq!(pools.map(ResourceBudget::used), before);
        assert_eq!(backend.get_uploads(), [] as [(String, u64); 0]);
    }
    Ok(())
}

#[test]
fn should_release_upload_workspace_when_provider_finishes_pinned_readback() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let bytes = b"immutable";
    let key = "sst/readback";
    std::fs::write(directory.path().join("source"), bytes)?;
    let backend = Arc::new(HeldReadback {
        inner: MockCloudBackend::new(),
        pending: parking_lot::Mutex::new(None),
    });
    let storage = HybridStorage::with_policy(
        Arc::new(CloudStorage::new(backend.clone(), String::new())),
        crate::hybrid::policy::StorageBudgetPolicy::default(),
    );
    let pool = ResourceBudget::new(160 * 1024 * 1024).with_owner("sibling compute");
    let worker = pool.child(pool.limit());
    let sibling = pool.child(pool.limit());
    let live = sibling.reserve(128 * 1024, "sibling compute")?;

    // Act
    std::thread::scope(|scope| -> MidgeResult<()> {
        let upload =
            scope.spawn(|| publish_source(&storage, key, directory.path(), bytes, &worker));
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        let held = loop {
            if let Some(held) = backend.pending.lock().take() {
                break held;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "expected pinned readback"
            );
            std::thread::yield_now();
        };
        let charge = held.reservation.as_ref().unwrap().bytes();
        assert!(charge >= FIXED_WORKSPACE);
        assert_settles_at(&worker, charge);
        assert_eq!(pool.used(), charge + live.bytes());
        held.callback.send(held.event).unwrap();
        let proof = upload.join().unwrap()?;
        // Delivering a callback alone cannot discharge the provider's clone.
        assert_settles_at(&worker, charge);
        let owners = pool.reservation_owners();
        assert_eq!(owners.len(), 2);
        assert_eq!(owners[0].name, "sibling compute");
        assert_eq!(owners[0].bytes, live.bytes());
        assert_eq!(owners[1].name, "immutable upload and readback");
        assert_eq!(owners[1].bytes, charge);
        eprintln!("after callback with provider clone {owners:?}");
        drop(held.reservation);
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while pool.used() > live.bytes() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }

        // Assert
        assert_eq!(worker.used(), 0);
        assert_eq!(pool.used(), live.bytes());
        assert_eq!(pool.reservation_owners().len(), 1);
        assert_eq!(backend.inner.get_uploads().len(), 1);
        assert_eq!(backend.inner.get_range_downloads(), [key]);
        drop(proof);
        Ok(())
    })?;
    drop(live);
    assert_eq!(pool.used(), 0);
    assert!(pool.reservation_owners().is_empty());
    Ok(())
}

#[test]
fn should_preserve_timeout_when_admitted_pinned_range_readback_exhausts_deadline() -> MidgeResult<()>
{
    // Arrange: actual HEAD and pinned range bytes are valid; only delivery is held.
    #[cfg(feature = "failpoints")]
    let _failpoint_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("source");
    let key = "sst/object";
    let bytes = vec![7; READBACK_BYTES];
    let size = u64::try_from(bytes.len()).unwrap();
    std::fs::write(&path, &bytes)?;
    let backend = Arc::new(HeldReadback {
        inner: MockCloudBackend::new(),
        pending: parking_lot::Mutex::new(None),
    });
    let (tx, rx) = mpsc::channel();
    backend.inner.submit_put(key, bytes.clone(), Vec::new(), tx);
    assert!(matches!(
        rx.recv().unwrap(),
        CloudEvent::Put { result: Ok(()), .. }
    ));
    backend.inner.clear_history();
    let (tx, rx) = mpsc::channel();
    backend.inner.submit_head(key, tx);
    let original_head = rx.recv().unwrap();
    let cloud: Arc<dyn StorageBackend> =
        Arc::new(CloudStorage::new(backend.clone(), String::new()));
    let (tx, _rx) = crossbeam::channel::unbounded();
    let storage = HybridStorage::new_with_class_stores_and_event_sender(
        cloud.clone(),
        cloud.clone(),
        cloud,
        tx,
        Duration::from_millis(100),
    );
    storage.enable_ephemeral_sst_cache(1024 * 1024);
    let budget = ResourceBudget::new(2 * 1024 * 1024);

    // Act: the real cloud callback adapter expires while the provider owns readback.
    let result = publish_source(&storage, key, directory.path(), &bytes, &budget);
    let charge_while_held = budget.used();
    let completion = backend.pending.lock().take();
    let valid_range = completion.as_ref().is_some_and(|held| {
        matches!(&held.event, CloudEvent::GetRange {
            key: actual_key, start: 0, end: Some(end), result: Ok(actual),
        } if actual_key == key && *end == size && actual == &bytes)
    });
    let retained_reservation = completion
        .as_ref()
        .is_some_and(|held| held.reservation.is_some());
    // Release every accepted payload before asserting even on the red baseline.
    if let Some(HeldReadbackCompletion {
        event,
        callback,
        reservation,
    }) = completion
    {
        drop(callback.send(event));
        drop(reservation);
    }
    let (tx, rx) = mpsc::channel();
    backend.inner.submit_get(key, tx);
    let remote_bytes = rx.recv().unwrap();
    let (tx, rx) = mpsc::channel();
    backend.inner.submit_head(key, tx);
    let unchanged_identity = matches!((original_head, rx.recv().unwrap()), (
        CloudEvent::Head { result: Ok(before), .. },
        CloudEvent::Head { result: Ok(after), .. },
    ) if before.same_version(&after) && before.size == size);

    // Assert: typed timeout cannot install proof, overwrite bytes, or release live charges.
    assert!(
        valid_range,
        "a successful actual identity-pinned range must be held"
    );
    assert!(retained_reservation);
    assert!(
        charge_while_held > 0,
        "accepted provider readback owns its workspace"
    );
    assert_eq!(backend.inner.get_range_downloads(), vec![key.to_string()]);
    assert_eq!(backend.inner.get_uploads(), [] as [(String, u64); 0]);
    assert!(matches!(remote_bytes, CloudEvent::Get { result: Ok(actual), .. } if actual == bytes));
    assert!(unchanged_identity);
    assert_eq!(std::fs::read(&path)?, bytes);
    assert_eq!(budget.used(), 0);
    assert!(
        matches!(&result, Err(MidgeError::Timeout(_))),
        "{:?}",
        result.as_ref().err()
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum ReceiptFault {
    None,
    WrongChecksum,
    Missing,
    TransientBeforeWrite,
    LostResponseAfterWrite,
    LostResponseThenFailedReadback { replaced: bool },
}

struct ReceiptPublication {
    inner: MockCloudBackend,
    fault: ReceiptFault,
    attempts: std::sync::atomic::AtomicUsize,
}

impl CloudReadCapability for ReceiptPublication {
    crate::cloud::forward_cloud_backend!(inner;
        submit_get, submit_get_with_metadata, submit_get_range);

    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: StorageObjectMetadata,
        timeout: Duration,
        callback: CloudCallback,
    ) {
        if let ReceiptFault::LostResponseThenFailedReadback { replaced } = self.fault {
            let reason = "injected readback failure".into();
            let _ = callback.send(CloudEvent::GetRange {
                key: key.into(),
                start,
                end: Some(end),
                result: Err(if replaced {
                    crate::cloud::CloudError::PreconditionFailed(reason)
                } else {
                    crate::cloud::CloudError::Transport(reason)
                }),
            });
            return;
        }
        self.inner
            .submit_get_range_with_identity(key, start, end, expected, timeout, callback);
    }
}

impl CloudWriteCapability for ReceiptPublication {
    crate::cloud::forward_cloud_backend!(inner; submit_put);

    fn supports_file_upload(&self) -> bool {
        matches!(
            self.fault,
            ReceiptFault::LostResponseAfterWrite
                | ReceiptFault::LostResponseThenFailedReadback { .. }
        )
    }

    fn write_file_with_receipt(
        &self,
        key: &str,
        source: StorageFileUpload,
        options: crate::cloud::CloudRequestOptions,
        callback: CloudCallback,
    ) {
        use crate::cloud::CloudError;
        let mut bytes = Vec::with_capacity(
            usize::try_from(source.size).expect("test upload size fits in memory"),
        );
        let mut offset = 0;
        while offset < source.size {
            let end = offset
                .saturating_add(source.part_size as u64)
                .min(source.size);
            match source.file.read_at(offset, end - offset) {
                Ok(part) if part.len() as u64 == end - offset => bytes.extend_from_slice(&part),
                Ok(_) => {
                    let _ = callback.send(CloudEvent::PutReceipt {
                        key: key.into(),
                        result: Err(CloudError::Protocol("short streaming test read".into())),
                    });
                    return;
                }
                Err(error) => {
                    let _ = callback.send(CloudEvent::PutReceipt {
                        key: key.into(),
                        result: Err(CloudError::Protocol(error.to_string())),
                    });
                    return;
                }
            }
            offset = end;
        }
        if crc32c::crc32c(&bytes) != source.content_crc32c {
            let _ = callback.send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Err(CloudError::Protocol(
                    "streaming test checksum mismatch".into(),
                )),
            });
            return;
        }
        let first = self.attempts.fetch_add(1, Ordering::AcqRel) == 0;
        let (tx, rx) = mpsc::channel();
        self.inner.submit_put(key, bytes, options.headers, tx);
        assert!(matches!(
            rx.recv().unwrap(),
            CloudEvent::Put { result: Ok(()), .. }
        ));
        if first {
            // The object commit succeeded, but the provider response was lost.
            // Publication must reconcile through the stable immutable key.
            let _ = callback.send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Err(CloudError::Transport(
                    "injected lost multipart completion".into(),
                )),
            });
            return;
        }
        let (tx, rx) = mpsc::channel();
        self.inner.submit_head(key, tx);
        let CloudEvent::Head {
            result: Ok(metadata),
            ..
        } = rx.recv().unwrap()
        else {
            panic!("streamed object must have an identity");
        };
        callback
            .send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Ok(Some(crate::StorageWriteReceipt {
                    metadata,
                    content_crc32c: source.content_crc32c,
                })),
            })
            .unwrap();
    }

    fn write_with_receipt(
        &self,
        key: &str,
        bytes: Vec<u8>,
        options: crate::cloud::CloudRequestOptions,
        callback: CloudCallback,
    ) {
        use crate::cloud::CloudError;
        let first = self.attempts.fetch_add(1, Ordering::AcqRel) == 0;
        if first && matches!(self.fault, ReceiptFault::TransientBeforeWrite) {
            callback
                .send(CloudEvent::PutReceipt {
                    key: key.into(),
                    result: Err(CloudError::ServerError("injected 503".into())),
                })
                .unwrap();
            return;
        }
        let checksum = crc32c::crc32c(&bytes);
        let (tx, rx) = mpsc::channel();
        self.inner.submit_put(key, bytes, options.headers, tx);
        assert!(matches!(
            rx.recv().unwrap(),
            CloudEvent::Put { result: Ok(()), .. }
        ));
        if first && matches!(self.fault, ReceiptFault::LostResponseAfterWrite) {
            callback
                .send(CloudEvent::PutReceipt {
                    key: key.into(),
                    result: Err(CloudError::Transport("injected lost response".into())),
                })
                .unwrap();
            return;
        }
        let (tx, rx) = mpsc::channel();
        self.inner.submit_head(key, tx);
        let CloudEvent::Head {
            result: Ok(metadata),
            ..
        } = rx.recv().unwrap()
        else {
            panic!("written object must have an identity");
        };
        let receipt =
            (!matches!(self.fault, ReceiptFault::Missing)).then_some(crate::StorageWriteReceipt {
                metadata,
                content_crc32c: checksum
                    ^ u32::from(matches!(self.fault, ReceiptFault::WrongChecksum)),
            });
        callback
            .send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Ok(receipt),
            })
            .unwrap();
    }
}

#[test]
fn should_reconcile_lost_streaming_completion_at_the_same_immutable_key() -> MidgeResult<()> {
    // Arrange: use the production streaming publication path and lose the
    // callback only after the immutable object has been committed.
    let directory = tempfile::tempdir()?;
    let bytes = vec![7; 11 * 1024 * 1024];
    std::fs::write(directory.path().join("source"), &bytes)?;
    let backend = Arc::new(ReceiptPublication {
        inner: MockCloudBackend::new(),
        fault: ReceiptFault::LostResponseAfterWrite,
        attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    let storage = HybridStorage::with_policy(
        Arc::new(CloudStorage::new(backend.clone(), String::new())),
        crate::hybrid::policy::StorageBudgetPolicy::default(),
    );
    // Room for a completion thread per range read, should none exit in time.
    let budget = ResourceBudget::new(128 * 1024 * 1024);

    // Act: the first publication has an unknown completion; a second call
    // exercises the same key again and must find the already committed object.
    let first = publish_source(
        &storage,
        "sst/lost-stream-completion",
        directory.path(),
        &bytes,
        &budget,
    );
    let second = publish_source(
        &storage,
        "sst/lost-stream-completion",
        directory.path(),
        &bytes,
        &budget,
    );

    // Assert: neither attempt creates a different key or re-uploads the body.
    assert!(
        first.is_ok(),
        "first reconciliation failed: {:?}",
        first.err()
    );
    assert!(
        second.is_ok(),
        "repeat publication failed: {:?}",
        second.err()
    );
    assert_eq!(backend.attempts.load(Ordering::Acquire), 1);
    assert_eq!(
        backend.inner.get_uploads(),
        [("sst/lost-stream-completion".into(), bytes.len() as u64)]
    );
    assert!(backend
        .inner
        .get_range_downloads()
        .contains(&"sst/lost-stream-completion".into()));
    assert_settles_at(&budget, 0);
    Ok(())
}

#[test]
fn should_report_corruption_only_when_a_streamed_object_changed() -> MidgeResult<()> {
    for replaced in [false, true] {
        // Arrange: the object is stored and its response is lost. Reading it
        // back hits a network error, or finds another object at its key.
        let directory = tempfile::tempdir()?;
        let bytes = vec![7; 11 * 1024 * 1024];
        std::fs::write(directory.path().join("source"), &bytes)?;
        let backend = Arc::new(ReceiptPublication {
            inner: MockCloudBackend::new(),
            fault: ReceiptFault::LostResponseThenFailedReadback { replaced },
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let storage = HybridStorage::with_policy(
            Arc::new(CloudStorage::new(backend.clone(), String::new())),
            crate::hybrid::policy::StorageBudgetPolicy::default(),
        );
        let budget = ResourceBudget::new(128 * 1024 * 1024);

        // Act
        let result = publish_source(&storage, "sst/unread", directory.path(), &bytes, &budget);

        // Assert
        let error = result.err().expect("an unverified upload must fail");
        assert!(
            error.to_string().contains("injected readback failure"),
            "{error:?}"
        );
        assert_eq!(
            matches!(error, MidgeError::Corruption(_)),
            replaced,
            "{error:?}"
        );
        assert_eq!(backend.inner.get_uploads().len(), 1);
        assert_settles_at(&budget, 0);
    }
    Ok(())
}

impl crate::cloud::CloudDeleteCapability for ReceiptPublication {
    crate::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl crate::cloud::CloudListCapability for ReceiptPublication {
    crate::cloud::forward_cloud_backend!(inner; submit_list);
}

impl CloudHeadCapability for ReceiptPublication {
    crate::cloud::forward_cloud_backend!(inner; submit_head);
}

impl CloudBackend for ReceiptPublication {}

#[test]
fn should_reconcile_immutable_publication_when_receipts_cover_the_exact_source_identity(
) -> MidgeResult<()> {
    for fault in [
        ReceiptFault::None,
        ReceiptFault::WrongChecksum,
        ReceiptFault::Missing,
        ReceiptFault::TransientBeforeWrite,
        ReceiptFault::LostResponseAfterWrite,
    ] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let bytes = vec![7; 256 * 1024];
        std::fs::write(directory.path().join("source"), &bytes)?;
        let backend = Arc::new(ReceiptPublication {
            inner: MockCloudBackend::new(),
            fault,
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut storage = HybridStorage::with_policy(
            Arc::new(CloudStorage::new(backend.clone(), String::new())),
            crate::hybrid::policy::StorageBudgetPolicy::default(),
        );
        storage.set_immutable_retry_policy(crate::cloud::CloudRetryPolicy {
            max_retries: 2,
            base_delay: Duration::ZERO,
        });
        let budget = ResourceBudget::new(4 * 1024 * 1024);

        // Act
        let result = publish_source(&storage, "sst/receipt", directory.path(), &bytes, &budget);

        // Assert
        if matches!(fault, ReceiptFault::WrongChecksum) {
            assert!(matches!(result, Err(MidgeError::Corruption(_))));
        } else {
            assert!(result.is_ok(), "{:?}", result.err());
        }
        assert_eq!(backend.inner.get_uploads().len(), 1);
        let readback = matches!(
            fault,
            ReceiptFault::Missing | ReceiptFault::LostResponseAfterWrite
        );
        assert_eq!(!backend.inner.get_range_downloads().is_empty(), readback);
        let attempts = 1 + usize::from(matches!(fault, ReceiptFault::TransientBeforeWrite));
        assert_eq!(backend.attempts.load(Ordering::Acquire), attempts);
        assert_settles_at(&budget, 0);
    }
    Ok(())
}
