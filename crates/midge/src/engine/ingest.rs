//! Direct transaction submission and write-stall backpressure.
//!
//! Runtime-side write draining owns transaction coalescing. Keeping each
//! caller submission distinct here preserves its snapshot sequence,
//! assertions, error, and timing attribution.

use crate::runtime::{next_request_id, RuntimeHandle, RuntimeResponse, TransactionSubmission};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

fn submit_timing_phase_start(enabled: bool) -> Option<Instant> {
    enabled.then(Instant::now)
}

fn record_submit_runtime_apply(started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        crate::diagnostics::record_transaction_submit_runtime_apply(started_at.elapsed());
    }
}

/// Per-column-family submission coordinator.
pub(crate) struct IngestCoordinator {
    cf_id: crate::engine::ColumnFamilyId,
    stall_flag: AtomicBool,
}

impl IngestCoordinator {
    pub fn new(cf_id: crate::engine::ColumnFamilyId) -> Self {
        Self {
            cf_id,
            stall_flag: AtomicBool::new(false),
        }
    }

    pub fn submit_ops(
        &self,
        runtime: &RuntimeHandle,
        submission: TransactionSubmission,
        collect_submit_timing: bool,
    ) -> MidgeResult<u64> {
        if submission.ops.is_empty() && submission.assertions.is_empty() {
            return Ok(0);
        }
        self.submit(
            runtime,
            submission.admission_timeout.is_some(),
            submission.ops.len(),
            collect_submit_timing,
            |request_id| runtime.send_apply_transaction_and_wait(request_id, submission),
        )
    }

    pub(crate) fn submit_spilled_ops(
        &self,
        runtime: &RuntimeHandle,
        submission: crate::runtime::SpilledTransactionSubmission,
        collect_submit_timing: bool,
    ) -> MidgeResult<u64> {
        if submission.source.is_empty() && submission.assertions.is_empty() {
            return Ok(0);
        }
        self.submit(
            runtime,
            submission.admission_timeout.is_some(),
            submission.source.len(),
            collect_submit_timing,
            |request_id| runtime.send_spilled_transaction_and_wait(request_id, submission),
        )
    }

    fn check_write_stall(&self, runtime: &RuntimeHandle) -> MidgeResult<()> {
        if self.stall_flag.load(Ordering::Acquire) {
            runtime.check_ingest_write_stall(self.cf_id)?;
            self.stall_flag.store(false, Ordering::Release);
        }
        Ok(())
    }

    fn submit(
        &self,
        runtime: &RuntimeHandle,
        may_wait: bool,
        expected_op_count: usize,
        collect_submit_timing: bool,
        send: impl FnOnce(u64) -> MidgeResult<RuntimeResponse>,
    ) -> MidgeResult<u64> {
        // A commit that may wait for room is not refused on a hint.
        if !may_wait {
            self.check_write_stall(runtime)?;
        }
        let request_id = next_request_id()?;
        let started_at = submit_timing_phase_start(collect_submit_timing);
        let response = send(request_id);
        record_submit_runtime_apply(started_at);
        match response? {
            RuntimeResponse::TransactionApplied {
                last_sequence,
                op_count,
                write_stall_hint,
                ..
            } => {
                self.stall_flag.store(write_stall_hint, Ordering::Release);
                if op_count != expected_op_count {
                    return Err(MidgeError::Internal(format!(
                        "Batch op count mismatch: expected {expected_op_count}, got {op_count}"
                    )));
                }
                Ok(last_sequence)
            }
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to ApplyTransaction".to_string(),
            )),
        }
    }
}
