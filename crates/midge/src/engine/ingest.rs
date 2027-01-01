//! Direct transaction submission and write-stall backpressure.
//!
//! Runtime-side write draining owns transaction coalescing. Keeping each
//! caller submission distinct here preserves its snapshot sequence,
//! assertions, error, and timing attribution.

use crate::runtime::{
    next_request_id, PendingCommit, RuntimeHandle, SentCommit, TransactionSubmission,
};
use cntryl_midge_core::common::MidgeResult;
use std::sync::atomic::{AtomicBool, Ordering};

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
        commit: PendingCommit,
    ) -> MidgeResult<SentCommit> {
        // A commit that may wait for room is not refused on a hint, and a
        // submitted one does not ask for it.
        let preflight = submission.admission_timeout.is_none() && !commit.is_submitted();
        self.submit(runtime, preflight, |request_id| {
            runtime.send_apply_transaction(request_id, submission, Some(commit))
        })
    }

    pub(crate) fn submit_spilled_ops(
        &self,
        runtime: &RuntimeHandle,
        submission: crate::runtime::SpilledTransactionSubmission,
        commit: PendingCommit,
    ) -> MidgeResult<SentCommit> {
        let preflight = submission.admission_timeout.is_none() && !commit.is_submitted();
        self.submit(runtime, preflight, |request_id| {
            runtime.send_spilled_transaction(request_id, submission, Some(commit))
        })
    }

    /// Remember that the last commit met write pressure.
    pub(crate) fn note_write_stall_hint(&self, hint: bool) {
        self.stall_flag.store(hint, Ordering::Release);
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
        preflight: bool,
        send: impl FnOnce(u64) -> MidgeResult<SentCommit>,
    ) -> MidgeResult<SentCommit> {
        if preflight {
            self.check_write_stall(runtime)?;
        }
        let request_id = next_request_id()?;
        send(request_id)
    }
}
