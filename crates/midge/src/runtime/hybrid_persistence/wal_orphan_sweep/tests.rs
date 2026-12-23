use super::*;
use crate::runtime::hybrid_persistence::tests::{
    fixture_manifest_frontier, SharedRetirementFixture,
};
use bytes::Bytes;
use cntryl_midge_durability::metadata::Manifest;
use cntryl_midge_durability::wal::cloud_catalog::{CatalogEntry, WalPublicationCatalog};
use cntryl_midge_durability::wal::format::segment::SegmentBuilder;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};
use cntryl_midge_storage::HybridStorage;
use std::sync::Arc;
use std::time::Duration;

struct Fixture {
    shared: SharedRetirementFixture,
    cloud: Arc<CloudStorage>,
    storage: Arc<HybridStorage>,
    catalog: WalPublicationCatalog,
    first: Vec<u8>,
}

impl Fixture {
    fn new() -> Self {
        let mut manifest = Manifest::default();
        fixture_manifest_frontier(&mut manifest, 0, 100);
        let shared = SharedRetirementFixture::new(&manifest);
        shared.publish(&manifest);
        let cloud = Arc::new(CloudStorage::with_mock());
        let storage = Arc::new(HybridStorage::with_policy(
            cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        storage
            .configure_object_inventories(cloud.clone(), cloud.clone())
            .unwrap();
        storage.configure_maintenance_memory(32 * 1024 * 1024);
        let mut catalog = WalPublicationCatalog::empty(2).unwrap();
        let mut entries = Vec::new();
        let mut previous = ChainLink::GENESIS;
        let mut first = Vec::new();
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        let io = BlockingCloud::new(&cloud, &deadline);
        for id in 1..=4 {
            let record = cntryl_midge_durability::wal::WalRecord::new(
                cntryl_midge_durability::wal::WalOpKind::Put,
                Bytes::from_static(b"key"),
                Some(Bytes::from_static(b"value")),
                id,
            );
            let (bytes, link) = SegmentBuilder::new(id, 1, previous).record(&record).seal();
            let key = cntryl_midge_durability::wal::segment_object_key(id, 1);
            let valid =
                cntryl_midge_durability::wal::cloud_segment::validate_segment_bytes(&key, &bytes)
                    .unwrap();
            entries.push(CatalogEntry::describing(&valid, &bytes));
            io.put_with_headers(&key, bytes.clone(), Vec::new())
                .unwrap();
            if id == 1 {
                first = bytes;
            }
            previous = link;
        }
        catalog.append_run(2, &entries).unwrap();
        catalog
            .retire_prefix(
                2,
                &entries[..3],
                cntryl_midge_durability::lease::SharedGenerationId::FIRST,
            )
            .unwrap();
        let fixture = Self {
            shared,
            cloud,
            storage,
            catalog,
            first,
        };
        fixture.write_catalog(&fixture.catalog);
        fixture
    }

    fn write_catalog(&self, catalog: &WalPublicationCatalog) {
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        let io = BlockingCloud::new(&self.cloud, &deadline);
        for key in [
            cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY,
            cntryl_midge_durability::wal::cloud_catalog::MIRROR_OBJECT_KEY,
        ] {
            io.put_with_headers(key, catalog.encode().unwrap(), Vec::new())
                .unwrap();
        }
    }

    fn sweep(&self, cursor: InventoryCursor) -> MidgeResult<OrphanSweepProgress> {
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        sweep_retired_wal_within(
            self.shared.orphan_context(&self.storage, &deadline),
            cursor,
            8,
            |_| Ok(()),
        )
    }

    fn object(&self, epoch: u64, id: u64) -> Option<Vec<u8>> {
        BlockingCloud::new(
            &self.cloud,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )
        .get_optional(&cntryl_midge_durability::wal::segment_object_key(id, epoch))
        .unwrap()
    }
}

#[test]
fn should_rediscover_retired_wal_when_anchor_committed_before_process_queue_was_lost() {
    // Arrange: valid catalog mutators produced this post-retirement image;
    // the replacement sweeper owns no original process-local delete queue.
    let fixture = Fixture::new();

    // Act
    let progress = fixture.sweep(InventoryCursor::default()).unwrap();

    // Assert
    assert_eq!(progress.deleted, 3);
    assert!(progress.pages <= 1 && progress.probes <= 8);
    for id in 1..=3 {
        assert!(fixture.object(1, id).is_none());
    }
    assert!(fixture.object(1, 4).is_some());
    let catalog = load_and_repair_catalog_within(
        &fixture.storage,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    )
    .unwrap()
    .unwrap();
    assert_eq!(catalog.catalog.anchor(), fixture.catalog.anchor());
    assert!(catalog.catalog.entry(4).is_some());
}

#[test]
fn should_retain_wal_candidates_without_valid_anchor_coverage() {
    // Arrange
    let fixture = Fixture::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    let io = BlockingCloud::new(&fixture.cloud, &deadline);
    let future = SegmentHeader {
        id: 1,
        epoch: 3,
        holder: [0; 16],
        first_seq: 1,
        prev: ChainLink::GENESIS,
    }
    .encode();
    io.put_with_headers(
        &cntryl_midge_durability::wal::segment_object_key(1, 3),
        future.to_vec(),
        Vec::new(),
    )
    .unwrap();
    let wrong = SegmentHeader {
        id: 2,
        epoch: 1,
        holder: [0; 16],
        first_seq: 999,
        prev: ChainLink::GENESIS,
    }
    .encode();
    io.put_with_headers(
        &cntryl_midge_durability::wal::segment_object_key(2, 1),
        wrong.to_vec(),
        Vec::new(),
    )
    .unwrap();

    // Act
    fixture.sweep(InventoryCursor::default()).unwrap();

    // Assert
    assert!(fixture.object(3, 1).is_some());
    assert!(fixture.object(1, 2).is_some());
    assert!(fixture.object(1, 4).is_some());
    assert!(fixture.object(1, 1).is_none());
}

#[test]
fn should_revisit_late_retired_put_without_restoring_catalog_membership() {
    // Arrange
    let fixture = Fixture::new();
    let first = fixture.sweep(InventoryCursor::default()).unwrap();
    assert!(fixture.object(1, 1).is_none());

    // Act: a predecessor's admitted PUT can finish after the successor sweep.
    BlockingCloud::new(
        &fixture.cloud,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    )
    .put_with_headers(
        &cntryl_midge_durability::wal::segment_object_key(1, 1),
        fixture.first.clone(),
        Vec::new(),
    )
    .unwrap();
    fixture.sweep(first.cursor).unwrap();

    // Assert
    assert!(fixture.object(1, 1).is_none());
    assert!(fixture.object(1, 4).is_some());
    assert!(fixture.catalog.entry(1).is_none());
}

#[test]
fn should_retain_wal_when_catalog_epoch_changes_before_conditional_delete() {
    // Arrange
    let fixture = Fixture::new();
    let mut successor = fixture.catalog.clone();
    successor.fence_to(3).unwrap();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    let mut validations = 0;

    // Act: the foreign epoch uses its own provider path, outside this
    // process's mutation mutex, between header proof and the final check.
    let result = sweep_retired_wal_within(
        fixture.shared.orphan_context(&fixture.storage, &deadline),
        InventoryCursor::default(),
        8,
        |_| {
            validations += 1;
            if validations == 2 {
                fixture.write_catalog(&successor);
            }
            Ok(())
        },
    );

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert!(fixture.object(1, 1).is_some());
}

/// Publish segment `id`, holding one record, by the writer of the fixture's
/// catalog, and retire every segment the catalog names, as a flush that covers
/// them does.
fn publish_and_retire(fixture: &mut Fixture, id: u64) {
    let epoch = fixture.catalog.fencing_epoch();
    let head = fixture.catalog.head();
    let record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        Bytes::from_static(b"key"),
        Some(Bytes::from_static(b"value")),
        head.last_seq + 2,
    );
    let (bytes, _) = SegmentBuilder::new(id, epoch, head).record(&record).seal();
    let key = cntryl_midge_durability::wal::segment_object_key(id, epoch);
    let valid =
        cntryl_midge_durability::wal::cloud_segment::validate_segment_bytes(&key, &bytes).unwrap();
    let entry = CatalogEntry::describing(&valid, &bytes);
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    BlockingCloud::new(&fixture.cloud, &deadline)
        .put_with_headers(&key, bytes, Vec::new())
        .unwrap();
    fixture.catalog.append_run(epoch, &[entry]).unwrap();
    let retired = fixture.catalog.entries().to_vec();
    fixture
        .catalog
        .retire_prefix(
            epoch,
            &retired,
            cntryl_midge_durability::lease::SharedGenerationId::FIRST,
        )
        .unwrap();
    fixture.write_catalog(&fixture.catalog);
}

#[test]
fn should_keep_set_aside_wal_when_the_anchor_later_passes_its_id() {
    // Arrange: salvage sets aside segment 4, the writer goes on with segment 5,
    // and a flush later retires segment 5.
    let mut fixture = Fixture::new();
    let set_aside = fixture.catalog.entries().to_vec();
    assert_eq!(set_aside.len(), 1);
    assert!(fixture
        .catalog
        .set_aside_suffix(2, Some(4), &set_aside, 4)
        .unwrap());
    fixture.write_catalog(&fixture.catalog);
    let before_new_writes = fixture.sweep(InventoryCursor::default()).unwrap();
    assert_eq!(before_new_writes.deleted, 3);
    assert!(fixture.object(1, 4).is_some());

    publish_and_retire(&mut fixture, 5);

    // Act
    let progress = fixture.sweep(InventoryCursor::default()).unwrap();

    // Assert: the retired segment goes, the one salvage never replayed stays.
    assert!(
        fixture.object(2, 5).is_none(),
        "deleted={}",
        progress.deleted
    );
    assert!(
        fixture.object(1, 4).is_some(),
        "the sweep deleted WAL that salvage set aside: deleted={}",
        progress.deleted
    );
}

#[test]
fn should_keep_set_aside_wal_when_another_writer_reopens_the_catalog() {
    for salvaged_by_older_build in [false, true] {
        // Arrange: salvage sets aside segment 4 and the process ends. An
        // older build did not name what it set aside.
        let mut fixture = Fixture::new();
        let set_aside = fixture.catalog.entries().to_vec();
        fixture
            .catalog
            .set_aside_suffix(2, Some(4), &set_aside, 4)
            .unwrap();
        let mut document: serde_json::Value =
            serde_json::from_slice(&fixture.catalog.encode().unwrap()).unwrap();
        if salvaged_by_older_build {
            document.as_object_mut().unwrap().remove("set_aside");
        }
        fixture.catalog =
            WalPublicationCatalog::decode(&serde_json::to_vec(&document).unwrap()).unwrap();

        // Act: the next writer takes the catalog over, and a flush retires
        // the segment it publishes.
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        let successor = fixture
            .shared
            .orphan_context(&fixture.storage, &deadline)
            .authority
            .store
            .acquire_leadership("writer")
            .unwrap();
        assert!(successor.epoch > 2);
        fixture.catalog.fence_to(successor.epoch).unwrap();
        publish_and_retire(&mut fixture, 5);
        let mut context = fixture.shared.orphan_context(&fixture.storage, &deadline);
        context.authority.writer_epoch = successor.epoch;
        sweep_retired_wal_within(context, InventoryCursor::default(), 8, |_| Ok(())).unwrap();

        // Assert
        assert!(fixture.object(successor.epoch, 5).is_none());
        assert!(
            fixture.object(1, 4).is_some(),
            "salvaged_by_older_build={salvaged_by_older_build}"
        );
    }
}

#[test]
fn should_leave_retired_wal_for_the_next_turn_when_a_capture_waits_for_the_lock() {
    // Arrange: the event loop tries a capture before each deletion.
    let fixture = Fixture::new();
    let deadline = OperationDeadline::unbounded();
    let context = fixture.shared.orphan_context(&fixture.storage, &deadline);
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());
    let sweep = |cursor| {
        sweep_retired_wal_within(context, cursor, 8, |_| {
            let capture = context.publication_lock.capture_control_cut(
                &fs,
                2,
                &OperationDeadline::from_budget(Duration::from_millis(100)),
            );
            assert!(capture.is_err(), "the sweep holds the lock");
            Ok(())
        })
        .unwrap()
    };

    // Act
    let first = sweep(InventoryCursor::default());
    let deleted = first.deleted;
    let second = sweep(first.cursor);
    sweep(second.cursor);

    // Assert: each turn gave way after one file, and none was forgotten.
    assert_eq!((deleted, second.deleted), (1, 1));
    for id in 1..=3 {
        assert!(fixture.object(1, id).is_none());
    }
    assert!(fixture.object(1, 4).is_some());
}
