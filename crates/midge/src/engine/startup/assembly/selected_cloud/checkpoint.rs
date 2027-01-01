//! The startup thread owns the complete replay cut until admission. Publish
//! each recovered family through the same ordered owner as a live flush.

use super::{
    check_scope, DeadlineScope, EngineMemory, MidgeError, MidgeResult, OpenOptions,
    OperationDeadline, RuntimeState,
};
use crate::runtime::actors::flush::{CloudFlushTask, FlushActor, FlushIdentity, FlushWorkerResult};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_durability::metadata::accounting::Origin;
use cntryl_midge_durability::selection::remote::{CheckpointReplay, CloudFlush};
use std::time::Instant;

// Recovery has accepted no user writes. All uploads have joined and any
// committed prefix is recoverable remotely.
pub(super) fn release_failed(state: &mut RuntimeState, opts: &OpenOptions) {
    let cleanup = state.wal.take_cloud_owner().and_then(|owner| {
        owner.release(&OperationDeadline::from_budget(opts.storage_io_timeout()))
    });
    super::report_cleanup(opts, cleanup.is_ok());
}

pub(super) fn publish(
    plan: CheckpointReplay,
    state: &mut RuntimeState,
    opts: &OpenOptions,
    workspace: &ResourceBudget,
    memory: &EngineMemory,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    let (send, receive) = crossbeam::channel::bounded(1);
    let mut actor = FlushActor::new_with_worker_count(&state.fs, false, &send, workspace, 1)?;
    drop(send);
    let handle = state
        .wal
        .cloud_owner()
        .ok_or_else(|| MidgeError::Fenced("missing cloud recovery writer".into()))?
        .flush_handle();
    let initial = state.cloud_selection()?.clone();
    // Only an explicit open timeout spans the whole replay. BlockingCloud
    // bounds each read callback independently. A checkpoint gets one storage
    // acknowledgement budget, shared by its submission and receipt.
    let replay = scope.map_or_else(OperationDeadline::unbounded, DeadlineScope::deadline);
    let result = plan.publish(&initial, &replay, |family, sequence, memtable, earlier| {
        check_scope(scope, "cloud recovery checkpoint")?;
        let deadline = replay.earlier(OperationDeadline::from_budget(opts.storage_io_timeout()));
        let identity = FlushIdentity {
            flush_id: state.next_flush_id,
            writer_epoch: state.writer_epoch,
            cf_id: family,
            sequence,
        };
        state.next_flush_id = state.next_flush_id.checked_add(1).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "recovery flush identities exhausted".into(),
            )
        })?;
        let task = CloudFlushTask {
            identity,
            builds: state.flush_metrics.builds.clone(),
            handle: handle.clone().for_recovery(scope.cloned(), earlier),
            timeout: deadline.remaining(),
            // Recovery waits for the receipt under this same deadline.
            publish_budget: None,
            memory: memory.clone(),
            previous: state.manifest.read_view_for(family),
            flush: CloudFlush {
                installed: state.cloud_selection()?.clone(),
                fs: state.fs.clone(),
                family,
                through: sequence,
                memtable,
                page_bytes: crate::config::SST_BLOCK_SIZE,
                compression: opts.compression_policy().clone(),
            },
        };
        let started = Instant::now();
        actor.submit_cloud(task)?;
        let receipt = receive_checkpoint(&mut actor, &receive, state, &deadline, scope);
        let accounting = state.metadata_accounting();
        let medium = state.metadata_medium();
        let elapsed = started.elapsed();
        accounting.publication_attempt(Origin::Recovery, medium, elapsed, receipt.is_err());
        accounting.flush_committed(Origin::Recovery, medium, receipt?, elapsed);
        accounting.selected_checkpoint_committed(Origin::Recovery, medium);
        cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_checkpoint");
        Ok(())
    });
    // A caller can time out before a worker returns. Keep the selected
    // owner and cache lock alive until every accepted upload has settled.
    #[cfg(any(test, feature = "failpoints"))]
    crate::engine::startup::test_control::actor_join_started();
    let joined = actor.shutdown_and_join();
    result.and(joined)
}

fn receive_checkpoint(
    actor: &mut FlushActor,
    receive: &crossbeam::channel::Receiver<FlushWorkerResult>,
    state: &mut RuntimeState,
    deadline: &OperationDeadline,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<u64> {
    #[cfg(any(test, feature = "failpoints"))]
    crate::engine::startup::test_control::before_publish_receive();
    check_scope(scope, "cloud recovery publication")?;
    let completion = receive
        .recv_timeout(deadline.remaining())
        .map_err(|error| {
            MidgeError::OutcomeUnknown(format!("missing recovery flush receipt: {error}"))
        })?;
    if !actor.take_completion(&completion) {
        return Err(MidgeError::Fenced(
            "foreign recovery flush completion".into(),
        ));
    }
    let FlushWorkerResult::Cloud(done) = completion else {
        return Err(MidgeError::Fenced("wrong recovery flush kind".into()));
    };
    actor.finish_pipeline(done.identity.flush_id);
    let receipt = done.result?;
    state.install_cloud_view(receipt.view)?;
    Ok(receipt.output_bytes)
}
