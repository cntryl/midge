use super::{
    Arc, CompressionPolicy, FlushIdentity, FlushWorkerResult, Fs, LocalFlushTask, MidgeError,
    MidgeResult, ResourceBudget, SkipListMemtable,
};
use crate::runtime::actors::flush::FlushActor;
use cntryl_midge_core::{
    common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
    simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
};
use cntryl_midge_durability::selection::local;

#[test]
fn should_retain_the_selected_cut_when_the_flush_worker_has_no_build_memory() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (journal, _) = local::open(fs.clone(), [1; 16], &memory, TIMEOUT)?;
    let (_writer, catalog) = journal.into_writer_with_catalog(memory.clone())?;
    let installed = Arc::new(catalog.selected(TIMEOUT)?);
    let before = installed.root().clone();
    let identity = FlushIdentity {
        flush_id: 1,
        writer_epoch: before.epoch,
        cf_id: 0,
        sequence: 2,
    };
    let memtable = Arc::new(SkipListMemtable::new());
    memtable.put_with_seq(b"key".to_vec(), b"unlogged".to_vec(), 1, None)?;
    let (tx, rx) = crossbeam::channel::bounded(1);
    let mut actor =
        FlushActor::new_with_memory_limit(&fs, false, &CompressionPolicy::None, &tx, 1)?;

    // Act
    actor.submit_local(LocalFlushTask {
        identity,
        memtable,
        catalog: catalog.clone(),
        memory,
        installed,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
        timeout: TIMEOUT,
    })?;
    let completion = rx.recv_timeout(TIMEOUT).unwrap();
    assert!(actor.take_completion(&completion));
    actor.finish_pipeline(identity.flush_id);
    actor.shutdown_and_join()?;

    // Assert
    let FlushWorkerResult::Local(completed) = completion else {
        panic!("wrong flush phase")
    };
    assert!(matches!(
        completed.result,
        Err(MidgeError::ResourceLimit(_))
    ));
    assert_eq!(*catalog.selected(TIMEOUT)?.root(), before);
    Ok(())
}

#[test]
fn should_leave_a_prepared_flush_recoverable_when_commit_fails() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (journal, replay) = local::open(fs.clone(), [1; 16], &memory, TIMEOUT)?;
    let (writer, catalog) = journal.into_writer_with_catalog(memory.clone())?;
    let installed = Arc::new(catalog.selected(TIMEOUT)?);
    let identity = FlushIdentity {
        flush_id: 1,
        writer_epoch: installed.root().epoch,
        cf_id: 0,
        sequence: 2,
    };
    let memtable = Arc::new(SkipListMemtable::new());
    memtable.put_with_seq(b"key".to_vec(), b"unlogged".to_vec(), 1, None)?;
    let (tx, rx) = crossbeam::channel::bounded(1);
    let mut actor = FlushActor::new(&fs, false, &CompressionPolicy::None, &tx)?;
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 2,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    actor.submit_local(LocalFlushTask {
        identity,
        memtable,
        catalog,
        memory,
        installed,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
        timeout: TIMEOUT,
    })?;
    let completion = rx.recv_timeout(TIMEOUT).unwrap();
    assert!(actor.take_completion(&completion));
    actor.finish_pipeline(identity.flush_id);
    actor.shutdown_and_join()?;
    drop(writer);
    device.power_loss_with(|_| 0);
    let root = local::read(&device.fs(), replay.root.database)?;
    let selected = local::Catalog::read(&device.fs(), &root)?;

    // Assert
    assert!(device.fired(fault));
    let FlushWorkerResult::Local(completed) = completion else {
        panic!("wrong flush phase")
    };
    assert_eq!(completed.identity, identity);
    assert!(matches!(
        completed.result,
        Err(MidgeError::OutcomeUnknown(_))
    ));
    assert!(selected.pending(root.publication));
    assert_eq!(selected.family_frontier(0)?, 0);
    assert_eq!(selected.tables().count(), 0);
    Ok(())
}
