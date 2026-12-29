use super::*;
use crate::selection::{
    remote::{CloudCheckpoint, RemoteStores},
    tests::{
        cache::append_one,
        wal::{batch, row},
    },
};
use cntryl_midge_core::common::{
    resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
};
use cntryl_midge_storage::cloud::BlockingCloud;

fn prefix(objects: &SimulatedObjectStore, name: &str) -> Arc<CloudStorage> {
    Arc::new(CloudStorage::new(Arc::new(objects.process()), name.into()))
}

fn split(objects: &SimulatedObjectStore, clock: &SimulatedClock) -> MidgeResult<ControlStore> {
    ControlStore::with_stores(
        RemoteStores::new(
            prefix(objects, "control"),
            prefix(objects, "journal"),
            prefix(objects, "tables"),
        ),
        DATABASE,
        Arc::new(clock.clone()),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )
}

// Substitute a valid claim for the same database and role but a different
// initialization attempt. Leave every selected object and its version intact.
fn replace_wal_claim(
    objects: &SimulatedObjectStore,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    let other = prefix(objects, "other");
    Namespace::new(DATABASE, [99; 16], Roles::WAL)?.claim_cloud(&other, "", deadline)?;
    let replacement = objects.object("other/NAMESPACE").unwrap();
    BlockingCloud::new(&prefix(objects, "journal"), deadline).put_with_headers(
        "NAMESPACE",
        replacement,
        vec![],
    )
}

#[test]
fn should_reject_a_staged_receipt_when_the_wal_namespace_changes() -> MidgeResult<()> {
    // Arrange
    let objects = SimulatedObjectStore::eager();
    let store = split(&objects, &SimulatedClock::new())?;
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16])?;
    cache.append(batch(1, 1), [Ok([row(2)])])?;
    let sealed = cache.rotate([9; 16])?;
    let staged =
        writer
            .upload_plan()?
            .stage_cached(&device.fs(), sealed.segment, &memory, &deadline)?;
    let control = "control/midge_primary_lease.json";
    let before = objects.object(control).unwrap();

    // Act
    replace_wal_claim(&objects, &deadline)?;
    let published = writer.publish_wal([10; 16], &staged, &deadline);

    // Assert
    assert!(
        published.is_err(),
        "selected a receipt from a replaced WAL store"
    );
    assert_eq!(objects.object(control), Some(before));
    assert_eq!(writer.wal_tip(), None);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_replay_the_private_suffix_once_when_the_shared_wal_uses_another_prefix() -> MidgeResult<()>
{
    // Arrange
    let objects = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = split(&objects, &clock)?;
    let device = CrashDevice::new();
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    // Anchor the cache at a shared cut that already names a WAL history page.
    writer.reserve_cache(32, 8, &deadline)?;
    append_one(worker.as_ref(), 4);
    worker.sync_with_timeout(TIMEOUT)?;
    let suffix = local::read(&device.fs(), DATABASE)?.active.unwrap();
    drop((worker, writer));
    device.power_loss_with(|_| 0);
    clock.advance(Duration::from_secs(34));

    // Act
    let reopened = split(&objects, &clock)?;
    let mut private = Vec::new();
    reopened.replay_with_cache(&device.fs(), &deadline, |_, row| {
        private.push(row.seq);
        Ok(())
    })?;
    let (_, _, recovered) =
        reopened.resume_cache(Arc::new(device.fs()), [9; 16], &memory, &deadline)?;
    let mut shared = Vec::new();
    let root = reopened.replay(&deadline, |_, row| {
        shared.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert_eq!(private, [2, 5]);
    assert_eq!(shared, private);
    assert_eq!(recovered.through, 6);
    let segment = history::cloud::key(suffix);
    let page = local::history_path(root.wal.unwrap().id).0;
    for key in [segment, page] {
        assert!(objects.object(&format!("journal/{key}")).is_some(), "{key}");
        assert!(objects.object(&format!("control/{key}")).is_none());
        assert!(objects.object(&format!("tables/{key}")).is_none());
    }
    drop(recovered);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_recheck_the_split_wal_namespace_when_inspecting_a_live_cache() -> MidgeResult<()> {
    // Arrange
    let objects = SimulatedObjectStore::eager();
    let store = split(&objects, &SimulatedClock::new())?;
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    append_one(worker.as_ref(), 4);
    worker.sync_with_timeout(TIMEOUT)?;
    let checkpoint = CloudCheckpoint {
        installed: writer.read_selection()?,
        prefix: worker.selected_prefix().unwrap(),
        cloud_through: 3,
        applied: 6,
        deadline,
    };
    let owner = writer.into_cache_owner(memory.clone(), TIMEOUT)?;
    let captured = owner
        .capture_inspection(checkpoint, memory.clone())?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    let before = objects.image();
    let report = captured.inspect(&fs, deadline)?;
    assert_eq!(objects.image().objects, before.objects);

    // Act
    replace_wal_claim(&objects, &deadline)?;
    let changed = objects.image();
    let rejected = captured.inspect(&fs, deadline);

    // Assert
    assert_eq!(report.wal_records, 2);
    assert_eq!(report.wal_boundary, Some(6));
    assert!(rejected.is_err(), "inspection trusted a replaced WAL store");
    assert_eq!(objects.image().objects, changed.objects);
    drop((captured, worker, owner));
    assert_eq!(memory.used(), 0);
    Ok(())
}
