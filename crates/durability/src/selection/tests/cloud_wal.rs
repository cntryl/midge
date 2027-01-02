use super::cloud::{cloud_root, control};
use super::wal::{batch, row};
use super::*;
use crate::selection::wal::{Link, SegmentWriter};
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_storage::object_store::{
    Failure, Fate, Operation, Schedule, SimulatedObjectStore,
};

fn segment(root: &Root, id: u64, previous: Option<Link>, begin: u64) -> (Vec<u8>, Prefix, Link) {
    let mut log = SegmentWriter::start(Vec::new(), root, id, previous).unwrap();
    log.append(batch(begin, 1), [Ok([row(begin + 1)])]).unwrap();
    let (bytes, prefix, summary) = log.seal().unwrap();
    (bytes, prefix, summary.link)
}

#[test]
fn should_restore_the_selected_cloud_cut_after_the_source_advances() {
    // Arrange
    let clock = SimulatedClock::new();
    let source_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let backup_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let target_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let source = control(&source_store, &clock);
    let backup = control(&backup_store, &clock);
    let target = control(&target_store, &clock);
    let deadline = OperationDeadline::unbounded();
    let pool = cntryl_midge_core::common::resource_budget::ResourceBudget::new(4 * 1024 * 1024);
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let (a, first, link) = segment(&root, 1, None, 1);
    let (b, second, _) = segment(&root, 2, Some(link), 5);
    let plan = writer.upload_plan().unwrap();
    let head = plan.stage(&a, first, None, &deadline).unwrap();
    let tail = plan.stage(&b, second, Some(link), &deadline).unwrap();
    writer.publish_wal([8; 16], &head, &deadline).unwrap();
    writer.create_family("events", [9; 16], &deadline).unwrap();
    let cut = source.backup(&backup, [10; 16], &pool, &deadline).unwrap();
    writer.publish_wal([11; 16], &tail, &deadline).unwrap();
    writer.drop_family(1, [12; 16], &deadline).unwrap();

    // Act
    let restored = backup.restore(&target, [13; 16], &pool, &deadline).unwrap();
    let fresh = control(&target_store, &clock);
    let mut rows = vec![];
    let selected = fresh
        .replay(&deadline, |_, record| {
            rows.push(record);
            Ok(())
        })
        .unwrap();
    let successor = fresh.acquire([14; 16], &deadline).unwrap();

    // Assert
    assert!(backup.acquire([15; 16], &deadline).is_err());
    let cloud = cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(target_store.process()),
        "db".to_owned(),
    );
    assert_eq!(
        Namespace::read_cloud(&cloud, "", &deadline).unwrap(),
        Some(Namespace::new(DATABASE, [13; 16], Roles::ALL).unwrap())
    );
    assert_eq!(restored, selected);
    assert_eq!(selected.predecessor, cut.identity().unwrap());
    assert_eq!(rows, [row(2)]);
    assert_eq!(successor.wal_tip(), Some(link));
    assert_eq!(successor.catalog().family_id("events"), Some(1));
    assert!(successor.upload_plan().is_err());
    assert!(!target_store
        .image()
        .objects
        .values()
        .any(|bytes| *bytes == b));
    assert_eq!(pool.used(), 0);
    let before = target_store.image();
    assert!(backup.restore(&target, [16; 16], &pool, &deadline).is_err());
    assert_eq!(before.objects, target_store.image().objects);
}

#[test]
fn should_reject_cloud_restore_before_target_claim_when_the_backup_is_damaged() {
    // Arrange
    let clock = SimulatedClock::new();
    let source_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let backup_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let target_store = SimulatedObjectStore::versioned(Schedule::Eager);
    let source = control(&source_store, &clock);
    let backup = control(&backup_store, &clock);
    let target = control(&target_store, &clock);
    let deadline = OperationDeadline::unbounded();
    let pool = cntryl_midge_core::common::resource_budget::ResourceBudget::new(4 * 1024 * 1024);
    source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let cut = source.backup(&backup, [8; 16], &pool, &deadline).unwrap();
    let path = format!("db/{}", local::metadata_path(&cut.manifest).unwrap().0);
    let mut image = backup_store.image();
    image.objects.remove(&path).unwrap();
    let broken = SimulatedObjectStore::from_image(Schedule::Eager, &image);

    // Act
    let result = control(&broken, &clock).restore(&target, [9; 16], &pool, &deadline);

    // Assert
    assert!(result.is_err());
    assert_eq!(target_store.keys(), [] as [String; 0]);
    assert_eq!(pool.used(), 0);
}

#[test]
fn should_keep_the_live_suffix_when_a_dropped_family_covers_only_the_first_segment() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let family = writer.create_family("events", [8; 16], &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let mut log = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let mut txn = batch(1, 1);
    txn.family = family;
    let mut first = row(2);
    first.cf_id = family;
    log.append(txn, [Ok([first])]).unwrap();
    let (a, prefix, summary) = log.seal().unwrap();
    let (b, last, _) = segment(&root, 2, Some(summary.link), 5);
    let plan = writer.upload_plan().unwrap();
    let head = plan.stage(&a, prefix, None, &deadline).unwrap();
    let tail = plan.stage(&b, last, Some(summary.link), &deadline).unwrap();
    writer.publish_wal([9; 16], &head, &deadline).unwrap();
    writer.publish_wal([10; 16], &tail, &deadline).unwrap();

    // Act
    writer.drop_family(family, [11; 16], &deadline).unwrap();
    let retired = writer.retire_covered([12; 16], &deadline).unwrap();
    let fresh = control(&store, &clock);
    let mut rows = vec![];
    let selected = fresh
        .replay(&deadline, |_, record| {
            rows.push(record);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(retired, 1);
    assert_eq!(selected.anchor, prefix.digest);
    assert_eq!(selected.anchor_sequence, 3);
    assert_eq!(rows, [row(6)]);
    assert!(store.image().objects.values().any(|body| *body == a));
}

#[test]
fn should_replay_a_transaction_across_multiple_bounded_cloud_ranges() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let mut log = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let mut big = row(2);
    big.value = Some(vec![47; 150_000].into());
    log.append(batch(1, 2), [Ok([big.clone()]), Ok([row(3)])])
        .unwrap();
    let (bytes, prefix, _) = log.seal().unwrap();
    let plan = writer.upload_plan().unwrap();
    let staged = plan.stage(&bytes, prefix, None, &deadline).unwrap();
    writer.publish_wal([8; 16], &staged, &deadline).unwrap();
    let start = store.trace().len();

    // Act
    let mut rows = vec![];
    source
        .replay(&deadline, |_, record| {
            rows.push(record);
            Ok(())
        })
        .unwrap();
    let reads = store.trace()[start..]
        .iter()
        .filter(|(request, _)| {
            request.operation == cntryl_midge_storage::object_store::Operation::RangeRead
                && request.key.starts_with("db/wal/")
        })
        .count();

    // Assert
    assert_eq!(rows, [big, row(3)]);
    assert!(
        reads >= 6,
        "each verification and replay pass needs at least three ranges"
    );
}

#[test]
fn should_exclude_a_late_upload_from_the_next_writer_epoch() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let plan = writer.upload_plan().unwrap();
    let (a, first, _) = segment(&root, 1, None, 1);
    writer.release(&deadline).unwrap();
    let mut next = source.acquire([8; 16], &deadline).unwrap();
    next.reserve([9; 16], 16, 4, &deadline).unwrap();

    // Act
    let late = plan.stage(&a, first, None, &deadline).unwrap();
    let stale = next.publish_wal([10; 16], &late, &deadline);
    let selected = source.read(&deadline).unwrap();
    let (b, second, _) = segment(&selected, 5, None, 17);
    let fresh = next
        .upload_plan()
        .unwrap()
        .stage(&b, second, None, &deadline)
        .unwrap();
    next.publish_wal([11; 16], &fresh, &deadline).unwrap();
    let mut rows = vec![];
    source
        .replay(&deadline, |_, record| {
            rows.push(record);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert_eq!(selected.wal, None);
    assert_eq!(rows, [row(18)]);
}

#[test]
fn should_wait_for_the_missing_predecessor_when_uploads_finish_in_reverse_order() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let (a, first, link) = segment(&root, 1, None, 1);
    let (b, second, tip) = segment(&root, 2, Some(link), 5);
    let plan = writer.upload_plan().unwrap();
    let last = plan.stage(&b, second, Some(link), &deadline).unwrap();

    // Act
    let gap = writer.publish_wal([8; 16], &last, &deadline);
    let unselected = source.read(&deadline).unwrap();
    let head = plan.stage(&a, first, None, &deadline).unwrap();
    writer.publish_wal([9; 16], &head, &deadline).unwrap();
    writer.publish_wal([10; 16], &last, &deadline).unwrap();
    let duplicate = writer.publish_wal([11; 16], &last, &deadline);
    writer.release(&deadline).unwrap();
    let fresh = control(&store, &clock);
    let mut rows = vec![];
    let selected = fresh
        .replay(&deadline, |_, row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(gap.is_err());
    assert_eq!(unselected, root);
    assert!(duplicate.is_err());
    assert_eq!(rows, [row(2), row(6)]);
    assert_eq!(selected.publication, [10; 16]);
    let successor = fresh.acquire([12; 16], &deadline).unwrap();
    assert_eq!(successor.wal_tip(), Some(tip));
    assert!(successor.upload_plan().is_err());
}

#[test]
fn should_refuse_a_changed_sealed_segment_before_delivering_any_rows_or_acquiring_the_lease() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = source.read(&deadline).unwrap();
    let plan = writer.upload_plan().unwrap();
    let (a, first, link) = segment(&root, 1, None, 1);
    let (b, second, _) = segment(&root, 2, Some(link), 5);
    let head = plan.stage(&a, first, None, &deadline).unwrap();
    let last = plan.stage(&b, second, Some(link), &deadline).unwrap();
    writer.publish_wal([8; 16], &head, &deadline).unwrap();
    writer.publish_wal([9; 16], &last, &deadline).unwrap();
    writer.release(&deadline).unwrap();
    let mut image = store.image();
    let body = image
        .objects
        .values_mut()
        .find(|bytes| **bytes == b)
        .unwrap();
    *body.last_mut().unwrap() ^= 1;
    let damaged = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    let fresh = control(&damaged, &clock);

    // Act
    let replay = fresh.replay(&deadline, |_, _| panic!("partial remote history"));
    let takeover = fresh.acquire([12; 16], &deadline);

    // Assert
    assert!(replay.is_err());
    assert!(takeover.is_err());
    assert_eq!(damaged.image().objects, image.objects);
}

#[test]
fn should_report_a_lost_segment_as_damage_when_it_disappears_during_a_read() {
    // Arrange: a reader that started before the live writer moved on.
    let clock = SimulatedClock::new();
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&objects, &clock);
    let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(10));
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let (bytes, prefix, _) = segment(&root, 1, None, 1);
    let plan = writer.upload_plan().unwrap();
    let staged = plan.stage(&bytes, prefix, None, &deadline).unwrap();
    writer.publish_wal([8; 16], &staged, &deadline).unwrap();
    let mut segment_keys = objects
        .keys()
        .into_iter()
        .filter(|key| key.contains("wal/0000"));
    let key = segment_keys.next_back().expect("uploaded segment");
    let key = key.strip_prefix("db/").expect("database prefix");
    let cloud = Arc::new(objects.process());
    let cloud = cntryl_midge_storage::cloud::CloudStorage::new(cloud, "db".to_owned());
    let io = cntryl_midge_storage::cloud::BlockingCloud::new(&cloud, &deadline);
    let head = io.range_identity(key).unwrap().expect("segment version");
    objects.delay_requests(&format!("db/{key}"), std::time::Duration::from_millis(200));
    let sizes = || {
        let trace = objects.trace();
        let heads = trace
            .iter()
            .filter(|(id, _)| id.operation == Operation::Head && id.key.contains("wal/0000000000"));
        heads.count()
    };
    let before = sizes();

    // Act
    let replayed = std::thread::scope(|scope| {
        let reader = scope.spawn(|| store.replay(&deadline, |_, _| Ok(())));
        while sizes() == before && !deadline.is_expired() {
            std::thread::yield_now();
        }
        io.delete_matching(key, head.clone()).unwrap();
        reader.join().unwrap()
    });

    // Assert
    assert!(
        matches!(replayed, Err(MidgeError::Corruption(_))),
        "{replayed:?}"
    );
}

#[test]
fn should_report_a_failed_read_as_temporary_when_the_provider_is_unavailable() {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&objects, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(10));
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let (bytes, prefix, _) = segment(&root, 1, None, 1);
    let plan = writer.upload_plan().unwrap();
    let staged = plan.stage(&bytes, prefix, None, &deadline).unwrap();
    writer.publish_wal([8; 16], &staged, &deadline).unwrap();
    objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["db/wal/".into()],
        operations: vec![Operation::RangeRead],
    });

    // Act
    let replayed = store.replay(&deadline, |_, _| Ok(()));

    // Assert: a caller may try again.
    assert!(matches!(replayed, Err(MidgeError::Io(_))), "{replayed:?}");
}

#[test]
fn should_refuse_a_replaced_segment_when_a_local_copy_still_matches() {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&objects, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(10));
    let memory = cntryl_midge_core::common::resource_budget::ResourceBudget::new(4 * 1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let (bytes, prefix, _) = segment(&root, 1, None, 1);
    let plan = writer.upload_plan().unwrap();
    let staged = plan.stage(&bytes, prefix, None, &deadline).unwrap();
    writer.publish_wal([8; 16], &staged, &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let cloud = Arc::new(objects.process());
    let cloud = cntryl_midge_storage::cloud::CloudStorage::new(cloud, "db".to_owned());
    let io = cntryl_midge_storage::cloud::BlockingCloud::new(&cloud, &deadline);
    let check = || {
        crate::selection::history::cloud::CheckedWal::read(
            &io,
            &root,
            writer.catalog(),
            3,
            &memory,
            |_| Some(std::io::Cursor::new(bytes.clone())),
            |_, _| Ok(()),
        )
        .map(drop)
    };
    let current = check();

    // Act: the same bytes under another version are not the selected object.
    let mut keys = objects.keys().into_iter();
    let key = keys.find(|key| key.contains("wal/0000")).unwrap();
    io.put_with_headers(key.strip_prefix("db/").unwrap(), bytes.clone(), vec![])
        .unwrap();
    let replaced = check();

    // Assert
    assert!(current.is_ok(), "{current:?}");
    assert!(
        matches!(replaced, Err(MidgeError::Corruption(_))),
        "{replaced:?}"
    );
}
