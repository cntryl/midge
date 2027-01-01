use super::{
    Arc, CompressionPolicy, FlushIdentity, FlushWorkerResult, Fs, LocalFlushTask, MidgeError,
    MidgeResult, ResourceBudget, SkipListMemtable,
};
use crate::runtime::actors::flush::FlushActor;
use cntryl_midge_core::{
    common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
    simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
};
use cntryl_midge_durability::{
    metadata::accounting::{Medium, Origin, Owner},
    selection::local,
};

#[test]
fn should_retain_the_selected_cut_when_the_flush_worker_has_no_build_memory() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (journal, _) = local::open(fs.clone(), [1; 16], &memory, TIMEOUT)?;
    let (_writer, catalog) = journal.into_writer_with_catalog(memory)?;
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
    let mut actor = FlushActor::new_with_memory_limit(&fs, false, &tx, 1)?;

    // Act
    actor.submit_local_build(super::LocalBuildTask {
        identity,
        builds: crate::runtime::state::FlushBuildMetrics::default(),
        memtable,
        installed,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
        limiter: None,
    })?;
    let completion = rx.recv_timeout(TIMEOUT).unwrap();
    assert!(actor.take_completion(&completion));
    actor.finish_pipeline(identity.flush_id);
    actor.shutdown_and_join()?;

    // Assert
    let FlushWorkerResult::LocalBuilt(completed) = completion else {
        panic!("wrong flush phase")
    };
    assert!(matches!(
        completed.result,
        Err(MidgeError::ResourceLimit(_))
    ));
    assert_eq!(*catalog.selected(TIMEOUT)?.root(), before);
    Ok(())
}

struct Fixture {
    device: CrashDevice,
    database: [u8; 16],
    accounting: Owner,
    installed: Arc<local::LocalSelection>,
    task: LocalFlushTask,
    actor: FlushActor,
    results: crossbeam::channel::Receiver<FlushWorkerResult>,
    _writer: Box<dyn cntryl_midge_durability::wal::WalWriter>,
}

/// One verified table of an unlogged row, ready to be published.
fn built() -> MidgeResult<Fixture> {
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (journal, replay) = local::open(fs.clone(), [1; 16], &memory, TIMEOUT)?;
    let (writer, catalog) = journal.into_writer_with_catalog(memory)?;
    let accounting = Owner::new();
    let catalog =
        catalog.with_accounting(&accounting, Origin::OrdinaryLocalFlush, Medium::Persistent);
    let installed = Arc::new(catalog.selected(TIMEOUT)?);
    let identity = FlushIdentity {
        flush_id: 1,
        writer_epoch: installed.root().epoch,
        cf_id: 0,
        sequence: 2,
    };
    let memtable = Arc::new(SkipListMemtable::new());
    memtable.put_with_seq(b"key".to_vec(), b"unlogged".to_vec(), 1, None)?;
    let (tx, results) = crossbeam::channel::bounded(1);
    let mut actor = FlushActor::new(&fs, false, &tx)?;
    actor.submit_local_build(super::LocalBuildTask {
        identity,
        builds: crate::runtime::state::FlushBuildMetrics::default(),
        memtable,
        installed: installed.clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
        limiter: None,
    })?;
    let build = results.recv_timeout(TIMEOUT).unwrap();
    assert!(actor.take_completion(&build));
    let FlushWorkerResult::LocalBuilt(completion) = build else {
        panic!("wrong flush phase")
    };
    Ok(Fixture {
        device,
        database: replay.root.database,
        accounting,
        installed: installed.clone(),
        task: LocalFlushTask {
            identity,
            table: completion.result?,
            catalog,
            installed,
            timeout: TIMEOUT,
        },
        actor,
        results,
        _writer: writer,
    })
}

#[test]
fn should_replace_root_once_when_a_local_flush_is_published() -> MidgeResult<()> {
    // Arrange
    let mut fixture = built()?;
    let before = fixture.installed.root().generation;

    // Act
    fixture.actor.submit_local(fixture.task)?;
    let completion = fixture.results.recv_timeout(TIMEOUT).unwrap();
    assert!(fixture.actor.take_completion(&completion));
    fixture.actor.finish_pipeline(1);
    fixture.actor.shutdown_and_join()?;

    // Assert
    let FlushWorkerResult::Local(completed) = completion else {
        panic!("wrong flush phase")
    };
    let receipt = completed.result?;
    assert_eq!(receipt.selection.root().generation, before + 1);
    assert_eq!(receipt.selection.catalog().family_frontier(0)?, 2);
    let measured = fixture.accounting.handle().snapshot();
    let counters = &measured
        .bucket(Origin::OrdinaryLocalFlush, Medium::Persistent)
        .counters;
    assert_eq!(counters.checkpoint_attempts, 1);
    assert_eq!(counters.operation_failures, 0);
    Ok(())
}

#[test]
fn should_keep_the_previous_selection_when_the_root_rename_of_a_flush_fails() -> MidgeResult<()> {
    // Arrange
    let mut fixture = built()?;
    let (device, identity) = (fixture.device, fixture.task.identity);
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    fixture.actor.submit_local(fixture.task)?;
    let completion = fixture.results.recv_timeout(TIMEOUT).unwrap();
    assert!(fixture.actor.take_completion(&completion));
    fixture.actor.finish_pipeline(identity.flush_id);
    fixture.actor.shutdown_and_join()?;
    device.power_loss_with(|_| 0);
    let root = local::read(&device.fs(), fixture.database)?;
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
    assert!(completed.publish_ns.is_some());
    let measured = fixture.accounting.handle().snapshot();
    let counters = &measured
        .bucket(Origin::OrdinaryLocalFlush, Medium::Persistent)
        .counters;
    assert_eq!(counters.checkpoint_attempts, 1);
    assert_eq!(counters.operation_failures, 1);
    assert_eq!(counters.snapshot_durable_count, 1);
    assert_eq!(counters.checkpoint_complete_count, 0);
    assert_eq!(counters.flush_committed_count, 0);
    assert_eq!(&root, fixture.installed.root());
    assert_eq!(selected.pending_count(), 0);
    assert_eq!(selected.family_frontier(0)?, 0);
    assert_eq!(selected.tables().count(), 0);
    Ok(())
}
