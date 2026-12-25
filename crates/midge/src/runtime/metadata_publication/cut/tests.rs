use super::MetadataPublicationLock;
use crate::runtime::hybrid_persistence::{
    mirror_captured_control_metadata_within, CloudMetadataMirrorAuthority,
    CloudMetadataMirrorContext,
};
use crate::runtime::{IntentLogEntry, IntentPersistence, PublicationPhase};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_core::io::{Fs, FsPath};
use cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore;
use cntryl_midge_durability::lease::LeaderStore;
use cntryl_midge_durability::metadata::{files, Manifest, ManifestEdit, ManifestPersistence};
use cntryl_midge_storage::cloud::CloudStorage;
use std::sync::Arc;
use std::time::Duration;

/// This synchronous provider has no completion thread or retained transport
/// buffer. Its admitted reservation remains owned until the real mock PUT
/// completes, allowing the regression's pool to hold exactly one source.
struct InlineCloudBackend {
    inner: cntryl_midge_storage::cloud::MockCloudBackend,
}

impl cntryl_midge_storage::cloud::CloudReadCapability for InlineCloudBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);

    fn read(
        &self,
        key: &str,
        options: cntryl_midge_storage::cloud::CloudReadOptions,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        // This fixture only requests whole immutable bodies. Its real mock
        // GET sends the complete body synchronously, so no relay stack or
        // payload remains after the reservation-carrying options are dropped.
        self.inner.submit_get(key, callback);
        drop(options);
    }
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for InlineCloudBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);

    fn submit_put_with_reservation(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        reservation: Option<Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        self.inner.submit_put(key, data, headers, callback);
        drop(reservation);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for InlineCloudBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}
impl cntryl_midge_storage::cloud::CloudListCapability for InlineCloudBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}
impl cntryl_midge_storage::cloud::CloudHeadCapability for InlineCloudBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}
impl cntryl_midge_storage::cloud::CloudBackend for InlineCloudBackend {}

struct DroppedSource {
    _directory: tempfile::TempDir,
    fs: Arc<dyn Fs>,
    lock: MetadataPublicationLock,
    memory: ResourceBudget,
    encoded: u64,
    witness_bytes: usize,
}

fn select_source_before_contended_drop() -> DroppedSource {
    let directory = tempfile::tempdir().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())
        .unwrap();
    ManifestPersistence::save_with_fs(&fs, &Manifest::default()).unwrap();
    let file = cntryl_midge_durability::metadata::FileMeta {
        name: cntryl_midge_core::cloud_layout::file_name(0, 0, 1),
        size_bytes: 3,
        content_crc32c: Some(crc32c::crc32c(b"sst")),
        smallest_seq: Some(1),
        largest_seq: Some(1),
        ..cntryl_midge_durability::metadata::FileMeta::default()
    };
    cntryl_midge_durability::metadata::store::ManifestStore::new(Arc::clone(&fs))
        .append(&ManifestEdit::Batch(vec![
            ManifestEdit::AddSst(file.clone()),
            ManifestEdit::AdvanceFlushFrontier {
                cf_id: 0,
                freeze_sequence: 1,
            },
        ]))
        .unwrap();
    IntentPersistence::save_with_fs(
        &fs,
        &[IntentLogEntry::FlushPublish {
            phase: PublicationPhase::ManifestPublished,
            cf_id: 0,
            sequence: 1,
            file_meta: cntryl_midge_durability::metadata::intent::FileMeta::from(&file),
        }],
    )
    .unwrap();
    let encoded = files::CLOUD_MIRRORED
        .iter()
        .map(|name| fs.metadata(&FsPath::new(*name)).unwrap().len)
        .sum::<u64>();
    let memory = ResourceBudget::new(usize::try_from(encoded).unwrap() * 16 + 4096);
    let lock = MetadataPublicationLock::default();
    lock.configure_capture_memory(memory.clone());
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    let cut = lock.capture_control_cut(&fs, 1, &deadline).unwrap();
    let cloud = CloudStorage::new(
        Arc::new(InlineCloudBackend {
            inner: cntryl_midge_storage::cloud::MockCloudBackend::new(),
        }),
        "one-cut".into(),
    );
    let store = FsLeaderStore::new(
        Arc::clone(&fs),
        cntryl_midge_durability::lease::LeaseClock::default(),
    );
    store.acquire_leadership("writer").unwrap();
    mirror_captured_control_metadata_within(
        CloudMetadataMirrorContext {
            cloud: &cloud,
            fs: fs.as_ref(),
            publication_lock: &lock,
            lock_wait_budget: Duration::from_secs(5),
            deadline: &deadline,
            authority: CloudMetadataMirrorAuthority {
                store: &store,
                holder_id: "writer",
                writer_epoch: 1,
            },
        },
        &cut,
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(lock.pending_captures(), 0);
    let registry = lock.cuts.lock();
    assert_eq!(registry.published_intents.len(), 1);
    let witness_bytes = registry
        .selected_terminal
        .as_ref()
        .unwrap()
        .witnesses
        .as_ref()
        .unwrap()
        .memory
        .bytes();
    let source = Arc::downgrade(&cut);
    drop(cut);
    assert!(source.upgrade().is_none());
    assert_eq!(memory.used(), witness_bytes);
    assert!(
        witness_bytes < memory.limit(),
        "finished source workspace must be released even while registry cleanup is blocked"
    );
    drop(registry);
    DroppedSource {
        _directory: directory,
        fs,
        lock,
        memory,
        encoded,
        witness_bytes,
    }
}

#[test]
fn should_admit_next_capture_when_final_source_drop_could_not_prune_its_receipt() {
    // Arrange: a selected ManifestPublished receipt owns the entire one-cut
    // pool's selected compact witness after its final source drop lost the
    // registry mutex race. Full body workspace is already released.
    let fixture = select_source_before_contended_drop();

    // Act
    let next = fixture
        .lock
        .capture_control_cut(
            &fixture.fs,
            1,
            &OperationDeadline::from_budget(Duration::from_secs(1)),
        )
        .unwrap();

    // Assert: byte admission first discards dead receipt ownership, without
    // changing the configured pool or dropping the new capture's charge.
    assert_eq!(fixture.lock.cuts.lock().published_intents.len(), 0);
    assert_eq!(fixture.lock.pending_captures(), 1);
    assert!(fixture.memory.used() <= fixture.memory.limit());
    assert!(next.memory_reservation().bytes()
        >= usize::try_from(fixture.encoded).unwrap()
            * super::RAW_CAPTURE_BYTES_PER_ENCODED_BYTE
            + 4096,
        "shared witness credit must leave the full body and decoder allowance independently charged");
    let witness = next.terminal_witnesses.as_ref().unwrap();
    let owned_allocations = std::mem::size_of_val(witness.as_ref())
        + std::mem::size_of_val(witness.digests.as_ref())
        + witness.memory.allocation_bytes()
        + 4 * std::mem::size_of::<usize>()
        + super::RECEIPT_COPIES
            * std::mem::size_of::<super::ReceiptEntry>()
            * witness.digests.len();
    assert!(witness.memory.bytes() >= owned_allocations);
    assert!(witness.memory.bytes() <= usize::try_from(fixture.encoded).unwrap() * 4);
    assert_eq!(next.cut_ordinal(), 2);
}

#[test]
fn should_admit_selected_body_read_when_final_source_drop_could_not_prune_its_receipt() {
    // Arrange
    let fixture = select_source_before_contended_drop();

    // Act: cold selected-body reconstruction enters through the same byte
    // admission boundary as capture, after no further source drop can run.
    let selected = fixture
        .lock
        .reserve_metadata_body_memory(fixture.encoded)
        .unwrap();

    // Assert
    assert_eq!(fixture.lock.cuts.lock().published_intents.len(), 0);
    assert_eq!(fixture.lock.pending_captures(), 0);
    assert!(fixture.memory.used() <= fixture.memory.limit());
    drop(selected);
    assert_eq!(fixture.memory.used(), fixture.witness_bytes);
}

#[test]
fn should_bound_cut_witness_storage_before_decoding_announced_members() {
    // Arrange: an oversized array contains an invalid first member, so a
    // count error proves rejection precedes member decode/allocation.
    let bodies = std::collections::BTreeMap::new();
    let mut raw = serde_json::json!({
        "writer_epoch": 1,
        "session": uuid::Uuid::new_v4().to_string(),
        "ordinal": 64,
        "digest": super::digest_bodies(&bodies),
        "covers": vec![serde_json::json!({}); 64],
    });
    let oversized = cntryl_midge_durability::metadata::codec::encode(5, &raw).unwrap();
    raw["covers"] = serde_json::json!((1..64)
        .map(|ordinal| serde_json::json!({
            "ordinal": ordinal, "digest": vec![0_u8; 32],
        }))
        .collect::<Vec<_>>());
    let maximum = cntryl_midge_durability::metadata::codec::encode(5, &raw).unwrap();

    // Act
    let rejected =
        cntryl_midge_durability::metadata::codec::decode::<super::MetadataCutProof>(5, &oversized);
    let accepted =
        cntryl_midge_durability::metadata::codec::decode::<super::MetadataCutProof>(5, &maximum)
            .unwrap();

    // Assert
    assert!(
        matches!(rejected, Err(cntryl_midge_core::common::MidgeError::Corruption(message))
        if message.contains("witness count exceeds limit"))
    );
    assert_eq!(accepted.covers.len(), 63);
    accepted.validate(&bodies).unwrap();
}

#[test]
fn should_keep_an_older_cut_when_its_publication_still_owns_it() {
    // Arrange: the first and last publications ended without a known outcome;
    // the middle one is still running and may yet be selected.
    let directory = tempfile::tempdir().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())
        .unwrap();
    ManifestPersistence::save_with_fs(&fs, &Manifest::default()).unwrap();
    let lock = MetadataPublicationLock::default();
    let deadline = OperationDeadline::unbounded();
    let capture = || lock.capture_control_cut(&fs, 1, &deadline).unwrap();
    drop(capture());
    let running = capture();
    let newest = capture();
    let while_newest_runs = lock.abandoned_cut().map(|cut| cut.cut_ordinal());
    drop(newest);

    // Act
    let abandoned = lock.abandoned_cut().map(|cut| cut.cut_ordinal());

    // Assert
    let pending = lock.cuts.lock().pending.keys().copied().collect::<Vec<_>>();
    assert_eq!(
        while_newest_runs, None,
        "a running publication is not idle work"
    );
    assert_eq!(abandoned, Some(3));
    assert_eq!(pending, vec![running.cut_ordinal(), 3]);
}

#[test]
fn should_refuse_a_capture_at_once_when_reclamation_holds_the_publication_lock() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())
        .unwrap();
    ManifestPersistence::save_with_fs(&fs, &Manifest::default()).unwrap();
    let lock = MetadataPublicationLock::default();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(20));
    let reclamation = lock.lock();

    // Act
    let refused = lock.capture_control_cut(&fs, 1, &deadline).err();
    let budget_left = !deadline.is_expired();
    let waits = lock.capture_waits();
    drop(reclamation);
    let admitted = lock.capture_control_cut(&fs, 1, &deadline);

    // Assert: the event loop went on, and its next attempt has priority.
    assert!(budget_left, "the capture waited for the lock");
    assert!(
        refused.is_some_and(|error| lock.capture_admission_retryable(&error)),
        "the caller cannot tell that it may try again"
    );
    assert!(waits);
    assert!(admitted.is_ok());
    assert!(!lock.capture_waits());
}
