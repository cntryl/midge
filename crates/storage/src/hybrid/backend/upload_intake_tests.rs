//! Upload admission tests: every durable segment uploads, and lack of memory
//! is a wait, not a failed attempt.

use super::super::{
    cb, policy, HeldUploads, HybridQueueLimits, HybridStorage, MidgeError, Mutex, StorageEvent,
    WalUploadRetryPolicy,
};
use super::*;
use crate::cloud::{
    CloudCallback, CloudEvent, CloudHeadCapability, CloudRequestOptions, CloudStorage,
    CloudWriteCapability, MockCloudBackend,
};
use cntryl_midge_core::io::FsLocation;
use std::time::Instant;

const PART: usize = crate::FILE_UPLOAD_PART_BYTES;

/// A segment that needs seven eighths of [`POOL_FOR_ONE`] in the test store.
const SEGMENT: usize = 128 * 1024;
const POOL_FOR_ONE: usize = 8 * SEGMENT;

/// A store that holds or answers uploads as a test needs.
struct TestStore {
    inner: MockCloudBackend,
    streams: bool,
    /// Uploads whose answer never comes keep their memory here.
    held: Option<Mutex<Vec<HeldUpload>>>,
    started: cb::Sender<Started>,
}

struct HeldUpload {
    key: String,
    data: Vec<u8>,
    options: CloudRequestOptions,
    callback: CloudCallback,
}

/// What one upload attempt sent, and the memory it held.
#[derive(Debug, PartialEq, Eq)]
struct Started {
    key: String,
    parts: usize,
    memory: usize,
}

impl TestStore {
    fn new(streams: bool, holds: bool) -> (Arc<Self>, cb::Receiver<Started>) {
        let (started, arrivals) = cb::unbounded();
        let store = Arc::new(Self {
            inner: MockCloudBackend::new(),
            streams,
            held: holds.then(|| Mutex::new(Vec::new())),
            started,
        });
        (store, arrivals)
    }

    fn started(&self, key: &str, parts: usize, options: &CloudRequestOptions) {
        let memory = options
            .reservation
            .as_ref()
            .expect("charged upload")
            .bytes();
        let key = key.to_string();
        let _ = self.started.send(Started { key, parts, memory });
    }

    /// Store the object, and answer without a receipt.
    fn store(&self, key: &str, data: Vec<u8>, options: CloudRequestOptions, to: &CloudCallback) {
        let (tx, rx) = mpsc::channel();
        self.inner.submit_put(key, data, options.headers, tx);
        let _ = to.send(rx.recv().expect("stored object"));
    }

    fn stored(&self, key: &str) -> Vec<u8> {
        use crate::cloud::CloudReadCapability;
        let (tx, rx) = mpsc::channel();
        self.inner.submit_get(key, tx);
        match rx.recv().expect("read object") {
            CloudEvent::Get {
                result: Ok(bytes), ..
            } => bytes,
            other => panic!("no object under {key}: {other:?}"),
        }
    }

    fn finish_oldest(&self) {
        let upload = self.held.as_ref().expect("holding store").lock().remove(0);
        self.store(&upload.key, upload.data, upload.options, &upload.callback);
    }
}

impl crate::cloud::CloudReadCapability for TestStore {
    crate::cloud::forward_cloud_backend!(inner; submit_get, submit_get_with_metadata,
        submit_get_range, submit_get_range_with_identity);
}
impl CloudWriteCapability for TestStore {
    crate::cloud::forward_cloud_backend!(inner; submit_put);

    fn supports_file_upload(&self) -> bool {
        self.streams
    }

    fn write_file_with_receipt(
        &self,
        key: &str,
        source: crate::StorageFileUpload,
        options: CloudRequestOptions,
        callback: CloudCallback,
    ) {
        let mut data = Vec::new();
        let mut parts = 0;
        while (data.len() as u64) < source.size {
            let start = data.len() as u64;
            let len = (source.size - start).min(source.part_size as u64);
            data.extend_from_slice(&source.file.read_at(start, len).expect("part"));
            parts += 1;
        }
        assert_eq!(crc32c::crc32c(&data), source.content_crc32c);
        self.started(key, parts, &options);
        self.store(key, data, options, &callback);
    }

    fn write_with_receipt(
        &self,
        key: &str,
        data: Vec<u8>,
        options: CloudRequestOptions,
        callback: CloudCallback,
    ) {
        self.started(key, 1, &options);
        let Some(held) = &self.held else {
            self.store(key, data, options, &callback);
            return;
        };
        held.lock().push(HeldUpload {
            key: key.into(),
            data,
            options,
            callback,
        });
    }
}
impl crate::cloud::CloudDeleteCapability for TestStore {
    crate::cloud::forward_cloud_backend!(inner; submit_delete);
}
impl crate::cloud::CloudListCapability for TestStore {
    crate::cloud::forward_cloud_backend!(inner; submit_list);
}
impl CloudHeadCapability for TestStore {
    crate::cloud::forward_cloud_backend!(inner; submit_head);
}
impl crate::cloud::CloudBackend for TestStore {}

fn storage_over(store: &Arc<TestStore>, memory: usize, timeout: Duration) -> HybridStorage {
    HybridStorage::with_policy_event_sender_and_limits(
        Arc::new(CloudStorage::new(store.clone(), String::new())),
        policy::StorageBudgetPolicy::default(),
        None,
        HybridQueueLimits {
            worker_concurrency: 2,
            upload_memory_bytes: memory,
            callback_timeout: timeout,
            wal_upload_retry: WalUploadRetryPolicy {
                base_delay: Duration::ZERO,
                max_delay: Duration::ZERO,
            },
            ..HybridQueueLimits::default()
        },
    )
}

fn enqueue(storage: &HybridStorage, directory: &tempfile::TempDir, id: u64, bytes: &[u8]) {
    let path = directory.path().join(format!("{id}.wal"));
    std::fs::write(&path, bytes).expect("segment");
    storage
        .enqueue_object_upload(id, format!("raw/{id}"), FsLocation::host_file(&path), id)
        .expect("queued upload");
}

/// Run uploads until none is queued, and return what they reported.
fn drain(storage: &HybridStorage) -> Vec<StorageEvent> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = Vec::new();
    while storage.pending_upload_count() > 0 {
        assert!(Instant::now() < deadline, "uploads never ended: {events:?}");
        events.extend(storage.process_uploads());
        std::thread::sleep(Duration::from_millis(1));
    }
    events
}

fn acknowledged(events: &[StorageEvent]) -> Vec<u64> {
    let mut ids: Vec<u64> = events
        .iter()
        .map(|event| match event {
            StorageEvent::CloudAck { segment_id, .. } => *segment_id,
            other => panic!("upload failed: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn segment(len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect()
}

#[test]
fn should_plan_an_upload_that_fits_the_empty_pool_when_segment_has_any_size() {
    // Arrange
    let (whole_objects, _whole) = TestStore::new(false, false);
    let (parts, _parts) = TestStore::new(true, false);
    let stores = [whole_objects, parts].map(|store| CloudStorage::new(store, String::new()));

    for store in &stores {
        for limit in [1, 7, 64 * 1024, 40 * 1024 * 1024, 256 * 1024 * 1024] {
            for size in [0, 1, 16 * 1024 * 1024, 40 * 1024 * 1024, u64::MAX] {
                // Act
                let plan = UploadPlan::new(size, store, limit);

                // Assert
                assert!(
                    plan.bytes + related_charges(limit) <= limit || plan.bytes == 0,
                    "{plan:?} of {size} bytes never fits {limit}"
                );
            }
        }
    }
}

#[test]
fn should_upload_oversized_segment_alone_when_store_takes_only_whole_objects() -> MidgeResult<()> {
    // Arrange: the large segment needs seven times the pool.
    let directory = tempfile::tempdir()?;
    let (store, arrivals) = TestStore::new(false, false);
    let pool = 8 * 1024 * 1024;
    let storage = storage_over(&store, pool, Duration::from_secs(20));
    let large = segment(pool);
    enqueue(&storage, &directory, 1, &large);
    enqueue(&storage, &directory, 2, b"small");

    // Act
    let events = drain(&storage);

    // Assert: the large one takes the pool, and nothing uploads beside it.
    assert_eq!(acknowledged(&events), [1, 2]);
    let started: Vec<Started> = arrivals.try_iter().collect();
    assert_eq!(started[0].key, "raw/1");
    assert_eq!(started[0].memory, pool - related_charges(pool));
    assert_eq!(started.len(), 2, "{started:?}");
    assert_eq!(store.stored("raw/1"), large);
    Ok(())
}

#[test]
fn should_upload_oversized_segment_in_parts_when_store_supports_them() -> MidgeResult<()> {
    // Arrange: seven copies of a part fit the pool, seven of the segment do not.
    let directory = tempfile::tempdir()?;
    let (store, arrivals) = TestStore::new(true, false);
    let pool = 40 * 1024 * 1024;
    let storage = storage_over(&store, pool, Duration::from_secs(20));
    let large = segment(2 * PART + 1);
    enqueue(&storage, &directory, 1, &large);

    // Act: the store gives no receipt, so this includes the full readback.
    let events = drain(&storage);

    // Assert
    assert_eq!(acknowledged(&events), [1]);
    assert_eq!(
        arrivals.try_iter().collect::<Vec<_>>(),
        [Started {
            key: "raw/1".into(),
            parts: 3,
            memory: 7 * PART,
        }]
    );
    assert_eq!(store.stored("raw/1"), large);
    Ok(())
}

#[test]
fn should_report_corruption_when_key_of_oversized_segment_holds_other_bytes() -> MidgeResult<()> {
    // Arrange: only the last byte of the stored object differs.
    let directory = tempfile::tempdir()?;
    let (store, _arrivals) = TestStore::new(true, false);
    let storage = storage_over(&store, 40 * 1024 * 1024, Duration::from_secs(20));
    let large = segment(2 * PART + 1);
    let mut other = large.clone();
    *other.last_mut().unwrap() ^= 1;
    let (tx, rx) = mpsc::channel();
    store
        .inner
        .submit_put("raw/1", other.clone(), Vec::new(), tx);
    rx.recv().expect("other object");
    enqueue(&storage, &directory, 1, &large);

    // Act
    let events = drain(&storage);

    // Assert
    assert!(
        matches!(
            events.as_slice(),
            [StorageEvent::CloudFail {
                failure_kind: crate::CloudUploadFailureKind::Corruption,
                ..
            }]
        ),
        "{events:?}"
    );
    assert_eq!(store.stored("raw/1"), other);
    Ok(())
}

#[test]
fn should_wait_for_upload_memory_when_running_upload_holds_it() -> MidgeResult<()> {
    // Arrange: two workers, and memory for one of the two segments.
    let directory = tempfile::tempdir()?;
    let (store, arrivals) = TestStore::new(false, true);
    let storage = storage_over(&store, POOL_FOR_ONE, Duration::from_secs(20));
    enqueue(&storage, &directory, 1, &segment(SEGMENT));
    enqueue(&storage, &directory, 2, &segment(SEGMENT));

    // Act: more than enough time for three refused attempts.
    let mut events = storage.process_uploads();
    let first = arrivals.recv_timeout(Duration::from_secs(10));
    for _ in 0..20 {
        events.extend(storage.process_uploads());
        std::thread::sleep(Duration::from_millis(10));
    }
    let waited = events.is_empty() && arrivals.is_empty();
    store.finish_oldest();
    let second = arrivals.recv_timeout(Duration::from_secs(10));
    store.finish_oldest();
    events.extend(drain(&storage));

    // Assert
    assert_eq!(first.expect("first upload").key, "raw/1");
    assert!(waited, "the second upload did not wait: {events:?}");
    assert_eq!(second.expect("second upload").key, "raw/2");
    assert_eq!(acknowledged(&events), [1, 2]);
    Ok(())
}

#[test]
fn should_stop_waiting_for_upload_memory_when_workers_shut_down() -> MidgeResult<()> {
    // Arrange: the store never answers, so the first upload keeps its memory.
    let directory = tempfile::tempdir()?;
    let (store, arrivals) = TestStore::new(false, true);
    let storage = storage_over(&store, POOL_FOR_ONE, Duration::from_millis(100));
    enqueue(&storage, &directory, 1, &segment(SEGMENT));
    enqueue(&storage, &directory, 2, &segment(SEGMENT));
    storage.process_uploads();
    arrivals
        .recv_timeout(Duration::from_secs(10))
        .expect("first upload");

    // Act
    let (done, reported) = cb::bounded(1);
    let stopper = std::thread::spawn(move || {
        storage.shutdown_wal_upload_worker();
        let _ = done.send(storage.process_uploads());
    });
    let events = reported.recv_timeout(Duration::from_secs(20));

    // Assert: the shutdown ends, and the local segment stays owed.
    let events = events.expect("shutdown hung on an upload that waits for memory");
    stopper.join().expect("stopper");
    assert!(arrivals.is_empty(), "an upload started during the shutdown");
    assert!(
        events.iter().any(|event| matches!(
            event,
            StorageEvent::CloudFail { segment_id: 2, failure_kind, .. }
                if !failure_kind.ends_upload()
        )),
        "{events:?}"
    );
    Ok(())
}

#[test]
fn should_queue_segment_above_byte_limit_when_upload_queue_is_empty() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let (store, _arrivals) = TestStore::new(false, false);
    let storage = HybridStorage::with_test_upload_limits(
        Arc::new(CloudStorage::new(store, String::new())),
        policy::StorageBudgetPolicy::default(),
        4,
        16,
    );

    // Act: the limit still holds back every segment behind the large one.
    enqueue(&storage, &directory, 1, &segment(100));
    let behind = storage.ensure_wal_upload_capacity(1);
    let stalled = storage.is_wal_upload_stalled(HeldUploads::default());
    let events = drain(&storage);

    // Assert
    assert!(matches!(behind, Err(MidgeError::WriteStall(_))));
    assert!(stalled);
    assert_eq!(acknowledged(&events), [1]);
    assert!(!storage.is_wal_upload_stalled(HeldUploads::default()));
    storage.ensure_wal_upload_capacity(100)?;
    Ok(())
}
