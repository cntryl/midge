use super::super::{flush::FlushCoordinator, EventLoop, FlushWorkerMode};
use super::FlushWorkerResult;
use crate::runtime::{
    snapshot_cache::SnapshotCache, state::LocalStartup, ResponseRouter, RuntimeConfig,
    RuntimeResponse, RuntimeState,
};
use cntryl_midge_core::{
    common::{
        resource_budget::ResourceBudget, MidgeError, MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT,
    },
    simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
};
use cntryl_midge_durability::{
    selection::{local, wal::Transaction},
    wal::{encoding::TxnBatchRecord, WalOpKind},
};
use std::{path::Path, sync::Arc};

mod traced_fs;
use traced_fs::{ReadTrace, TracedFs};

fn recv_flush_result(event_loop: &EventLoop) -> FlushWorkerResult {
    event_loop
        .pipeline
        .flush_worker_result_rx
        .recv_timeout(std::time::Duration::from_mins(2))
        .expect("flush worker result")
}

fn recover(device: &CrashDevice, owner: u8, memory: &ResourceBudget) -> MidgeResult<RuntimeState> {
    RuntimeState::try_from(LocalStartup {
        db_path: Path::new("selected"),
        fs: Arc::new(device.fs()),
        owner: [owner; 16],
        memory,
        timeout: DEFAULT_STORAGE_IO_TIMEOUT,
    })
}

fn recovered_loop(device: &CrashDevice, memory: &ResourceBudget) -> MidgeResult<EventLoop> {
    log_row(device, memory, b"logged")?;
    event_loop(recover(device, 3, memory)?)
}

/// Leave one selected row for the next writer to replay.
fn log_row(device: &CrashDevice, memory: &ResourceBudget, value: &[u8]) -> MidgeResult<()> {
    let (mut journal, _) = local::open(
        Arc::new(device.fs()),
        [1; 16],
        memory,
        DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    journal.append(
        Transaction {
            id: 1,
            family: 0,
            begin: 1,
            commit: 3,
        },
        [Ok([TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: b"key".as_slice().into(),
            value: Some(value.to_vec().into()),
            seq: 2,
            expiration: None,
            range_end: None,
        }])],
    )?;
    journal.sync_group([2; 16])?;
    Ok(())
}

fn event_loop(state: RuntimeState) -> MidgeResult<EventLoop> {
    let config = RuntimeConfig {
        writer_epoch: state.writer_epoch,
        ..RuntimeConfig::default()
    };
    EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        &config,
        FlushWorkerMode::Inline,
    )
}

#[test]
fn should_replace_replayed_rows_with_a_verified_table_when_flushing_after_takeover(
) -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let mut runtime = recovered_loop(&device, &memory)?;
    let cache = Arc::new(SnapshotCache::new());
    runtime.set_snapshot_cache(cache.clone());
    runtime.publish_snapshot();
    let (_, pinned) = cache.load_family(0).unwrap();
    let response = runtime.routing.router.register(42, "FlushMemtable");
    assert!(runtime.state.sequence > runtime.state.applied_sequence);

    // Act
    FlushCoordinator::flush_memtable(&mut runtime, 42, 0);
    let reply = response.recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    assert!(matches!(reply, RuntimeResponse::Ok { .. }), "{reply:?}");
    let (_, flushed) = cache.load_family(0).unwrap();
    assert!(runtime.state.column_families[&0]
        .immutable_memtables
        .is_empty());
    assert!(!runtime.publication.publication_gate.is_active());
    drop(runtime);
    device.power_loss_with(|_| 0);
    let reopened = recover(&device, 4, &memory)?;
    cache.publish_from_state(&reopened, 0, None);
    let (_, restored) = cache.load_family(0).unwrap();

    // Assert
    assert_eq!(reopened.local_selection()?.catalog().family_frontier(0)?, 3);
    assert_eq!(reopened.column_families[&0].memtable.size_bytes(), 0);
    assert_eq!(flushed.pinned_sst_names().len(), 1);
    assert_eq!(flushed.pinned_sst_names(), restored.pinned_sst_names());
    assert!(pinned.pinned_sst_names().is_empty());
    for snapshot in [pinned, flushed, restored] {
        assert_eq!(snapshot.get(b"key", 3)?, Some(b"logged".to_vec()));
    }
    Ok(())
}

#[test]
fn should_launch_background_compaction_when_a_selected_flush_reaches_the_trigger() -> MidgeResult<()>
{
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let mut runtime = recovered_loop(&device, &memory)?;
    runtime.pipeline.inline_flush_worker = false;
    runtime.state.set_compaction_enabled(true);
    runtime
        .actors
        .compaction_actor
        .set_l0_file_count_threshold(1);
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    runtime.pipeline.worker_msg_tx = Some(worker_tx);
    let response = runtime.routing.router.register(42, "FlushMemtable");

    // Act
    FlushCoordinator::flush_memtable(&mut runtime, 42, 0);
    let build = recv_flush_result(&runtime);
    assert!(matches!(build, FlushWorkerResult::LocalBuilt(_)));
    runtime.handle_flush_worker_result(build);
    let result = recv_flush_result(&runtime);
    runtime.handle_flush_worker_result(result);

    // Assert
    assert!(matches!(
        response.try_recv().unwrap(),
        RuntimeResponse::Ok { .. }
    ));
    assert_eq!(
        runtime.state.local_selection()?.catalog().tables().count(),
        1
    );
    assert_eq!(runtime.actors.compaction_actor.active_count(), 1);
    Ok(())
}

#[test]
fn should_fence_the_frozen_rows_when_installing_a_committed_flush_fails() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let mut runtime = recovered_loop(&device, &memory)?;
    runtime.pipeline.inline_flush_worker = false;
    let cache = Arc::new(SnapshotCache::new());
    runtime.set_snapshot_cache(cache.clone());
    runtime.publish_snapshot();
    let (_, pinned) = cache.load_family(0).unwrap();
    let frozen = runtime.state.column_families[&0].memtable.clone();
    let flush_id = runtime.freeze_active_memtable(0)?.unwrap();
    runtime.schedule_next_flush_worker();
    let waiters = [42, 43].map(|request_id| {
        let response = runtime.routing.router.register(request_id, "FlushMemtable");
        FlushCoordinator::flush_memtable(&mut runtime, request_id, 0);
        (request_id, response)
    });
    let build = recv_flush_result(&runtime);
    assert!(matches!(build, FlushWorkerResult::LocalBuilt(_)));
    runtime.handle_flush_worker_result(build);
    let result = recv_flush_result(&runtime);
    let FlushWorkerResult::Local(completion) = &result else {
        panic!("expected a local flush")
    };
    let receipt = completion.result.as_ref().unwrap();
    let (selected, table) = (&receipt.selection, receipt.table);
    let committed = selected.root().clone();
    let name = table.name();
    assert_eq!(local::read(&device.fs(), committed.database)?, committed);
    assert_eq!(selected.catalog().family_frontier(0)?, 3);
    assert!(waiters.iter().all(|(_, reply)| reply.is_empty()));
    let fault = device.inject(Fault {
        op: FaultOp::Read,
        path: name.clone(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    runtime.handle_flush_worker_result(result);
    runtime.state.make_immutable_flush_retry_due(0);
    runtime.schedule_next_flush_worker();
    let retry = runtime.routing.router.register(44, "FlushMemtable");
    FlushCoordinator::flush_memtable(&mut runtime, 44, 0);
    let (_, retained) = cache.load_family(0).unwrap();

    // Assert
    assert!(device.fired(fault));
    for (expected, reply) in waiters {
        assert!(matches!(
            reply.try_recv().unwrap(),
            RuntimeResponse::Error {
                request_id, error: MidgeError::OutcomeUnknown(_),
            } if request_id == expected
        ));
    }
    assert!(matches!(
        retry.try_recv().unwrap(),
        RuntimeResponse::Error {
            request_id: 44,
            error: MidgeError::Fenced(_)
        }
    ));
    assert!(matches!(
        runtime.state.ensure_metadata_current(),
        Err(MidgeError::Fenced(_))
    ));
    assert!(!runtime.actors.flush_actor.is_inflight());
    assert!(!runtime.publication.publication_gate.is_active());
    let (_, flush) = runtime.state.immutable_flush_by_id(flush_id).unwrap();
    assert!(Arc::ptr_eq(&flush.memtable, &frozen));
    let installed = runtime.state.local_selection()?;
    assert_eq!(installed.catalog().family_frontier(0)?, 0);
    assert_eq!(local::read(&device.fs(), committed.database)?, committed);
    for snapshot in [&pinned, &retained] {
        assert!(snapshot.pinned_sst_names().is_empty());
        assert_eq!(snapshot.get(b"key", 3)?, Some(b"logged".to_vec()));
    }

    drop(runtime);
    device.power_loss_with(|_| 0);
    let reopened = recover(&device, 4, &memory)?;
    cache.publish_from_state(&reopened, 0, None);
    let (_, restored) = cache.load_family(0).unwrap();
    assert_eq!(restored.get(b"key", 3)?, Some(b"logged".to_vec()));
    assert_eq!(restored.pinned_sst_names().len(), 1);
    assert!(restored.pinned_sst_names().contains(&name));
    assert_eq!(reopened.column_families[&0].memtable.size_bytes(), 0);
    assert_eq!(
        reopened.local_selection()?.root().manifest,
        committed.manifest
    );
    Ok(())
}

#[test]
fn should_not_read_the_whole_output_on_the_event_loop_when_installing_a_flush() -> MidgeResult<()> {
    // Arrange: an output far larger than the tail that opening a reader reads.
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(32 * 1024 * 1024);
    // Pseudo-random bytes, so compression cannot shrink the value away.
    let value: Vec<u8> = (0..1_u32 << 20)
        .scan(0x9e37_79b9_u32, |state, _| {
            *state ^= *state << 13;
            *state ^= *state >> 17;
            *state ^= *state << 5;
            Some(state.to_le_bytes()[0])
        })
        .collect();
    log_row(&device, &memory, &value)?;
    let trace = ReadTrace::default();
    let fs = Arc::new(TracedFs {
        inner: device.fs(),
        trace: trace.clone(),
    });
    let mut runtime = event_loop(RuntimeState::try_from(LocalStartup {
        db_path: Path::new("selected"),
        fs,
        owner: [3; 16],
        memory: &memory,
        timeout: DEFAULT_STORAGE_IO_TIMEOUT,
    })?)?;
    runtime.pipeline.inline_flush_worker = false;
    let response = runtime.routing.router.register(42, "FlushMemtable");
    FlushCoordinator::flush_memtable(&mut runtime, 42, 0);
    let build = recv_flush_result(&runtime);
    runtime.handle_flush_worker_result(build);
    let result = recv_flush_result(&runtime);
    let FlushWorkerResult::Local(completion) = &result else {
        panic!("expected a local flush")
    };
    let receipt = completion.result.as_ref().unwrap();
    let output = receipt.selection.catalog().tables().next().unwrap().1;
    let (name, length) = (output.id().name(), output.length());
    trace.clear();

    // Act
    runtime.handle_flush_worker_result(result);

    // Assert
    assert!(matches!(
        response.try_recv().unwrap(),
        RuntimeResponse::Ok { .. }
    ));
    let read = trace.read_here(&name);
    assert!(
        read < length,
        "the event loop read {read} of {length} bytes"
    );
    Ok(())
}
