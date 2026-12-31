use super::*;
use crate::selection::{
    history,
    remote::{BackupCapture, CloudCheckpoint, RemoteStores},
    tests::cache::append_one,
};
use cntryl_midge_core::common::{
    resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
};

struct Split {
    control: SimulatedObjectStore,
    wal: SimulatedObjectStore,
    sst: SimulatedObjectStore,
}

impl Split {
    fn new() -> Self {
        Self {
            control: SimulatedObjectStore::versioned(Schedule::Eager),
            wal: SimulatedObjectStore::versioned(Schedule::Eager),
            sst: SimulatedObjectStore::versioned(Schedule::Eager),
        }
    }

    fn store(&self) -> MidgeResult<ControlStore> {
        let cloud = |objects: &SimulatedObjectStore| {
            Arc::new(CloudStorage::new(Arc::new(objects.process()), "db".into()))
        };
        ControlStore::with_stores(
            RemoteStores::new(cloud(&self.control), cloud(&self.wal), cloud(&self.sst)),
            DATABASE,
            Arc::new(SimulatedClock::new()),
            Duration::from_secs(30),
            Duration::from_secs(2),
        )
    }

    fn assert_copied_cut(&self, root: &Root) -> MidgeResult<()> {
        let page = history::history_path(root.wal.as_ref().unwrap().id);
        let history = format!("db/{page}");
        assert!(self.wal.object(&history).is_some(), "missing WAL history");
        assert!(self.control.object(&history).is_none());
        let segments = |objects: &SimulatedObjectStore| {
            objects
                .keys()
                .iter()
                .filter(|key| key.starts_with("db/wal/"))
                .count()
        };
        assert_eq!(segments(&self.wal), 1);
        assert_eq!(segments(&self.control), 0);
        assert!(self.control.object("db/midge_primary_lease.json").is_some());
        for reference in [&root.manifest, &root.intents] {
            let key = format!("db/{}", local::metadata_path(reference)?);
            assert!(self.control.object(&key).is_some());
            assert!(self.wal.object(&key).is_none());
        }
        assert_eq!(self.sst.keys(), ["db/NAMESPACE"]);
        Ok(())
    }
}

#[test]
fn should_restore_only_the_captured_wal_when_copying_across_split_stores() -> MidgeResult<()> {
    // Arrange
    let source = Split::new().store()?;
    let archive = Split::new();
    let target = Split::new();
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline)?;
    let installed = writer.read_selection()?;
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
        .into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory.clone(), TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    let seal = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    let first = seal.publication.recv_timeout(TIMEOUT).unwrap()?;
    let cut = owner
        .capture_backup(BackupCapture {
            checkpoint: CloudCheckpoint {
                installed,
                prefix: first.next,
                cloud_through: first.tip.unwrap().last_sequence,
                applied: 3,
                deadline,
            },
            memory: memory.clone(),
        })?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    append_one(worker.as_ref(), 4);
    let later = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    later.publication.recv_timeout(TIMEOUT).unwrap()?;
    drop(worker);
    owner.release(&deadline)?;

    // Act
    let backup = cut.copy_to(&archive.store()?, [9; 16], &deadline)?;
    archive.assert_copied_cut(&backup)?;
    let restored = archive
        .store()?
        .restore(&target.store()?, [10; 16], &memory, &deadline)?;
    let mut rows = Vec::new();
    let reopened = target.store()?.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    target.assert_copied_cut(&restored)?;
    assert_eq!(backup.predecessor, first.selected.identity()?);
    assert_eq!(restored.predecessor, backup.identity()?);
    assert_eq!(restored, reopened);
    assert_eq!(rows, [2]);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_a_split_backup_with_an_sst_namespace_from_a_different_attempt() -> MidgeResult<()>
{
    // Arrange
    let source = Split::new().store()?;
    let mut archive = Split::new();
    let other = Split::new();
    let target = Split::new();
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    source
        .initialize([7; 16], cloud_root(), &deadline)?
        .release(&deadline)?;
    source.backup(&archive.store()?, [8; 16], &memory, &deadline)?;
    source.backup(&other.store()?, [9; 16], &memory, &deadline)?;
    archive.sst = other.sst;

    // Act
    let result = archive
        .store()?
        .restore(&target.store()?, [10; 16], &memory, &deadline);

    // Assert
    assert!(result.is_err(), "accepted an unrelated SST namespace");
    assert_eq!(target.control.keys(), Vec::<String>::new());
    assert_eq!(target.sst.keys(), Vec::<String>::new());
    assert_eq!(target.wal.keys(), Vec::<String>::new());
    assert_eq!(memory.used(), 0);
    Ok(())
}
