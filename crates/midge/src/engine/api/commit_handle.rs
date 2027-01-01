//! Commits that the engine owns until it answers them.

use crate::diagnostics::{RuntimeDiagnostics, WriteAdmissionRejection};
use crate::engine::ingest::IngestCoordinator;
use crate::runtime::snapshot_pins::SnapshotPinRegistry;
use crate::runtime::{CommitObserver, RuntimeResponse, RuntimeTransactionGuard, SentCommit};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::telemetry::metrics::CommitDurabilityKind;
use crossbeam::channel::{Receiver, RecvTimeoutError};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// What a commit holds until the runtime answers it.
pub(crate) struct CommitRelease {
    pub(crate) pins: Arc<SnapshotPinRegistry>,
    pub(crate) snapshot_id: u64,
    pub(crate) guard: Option<RuntimeTransactionGuard>,
    pub(crate) diagnostics: Arc<RuntimeDiagnostics>,
    pub(crate) coordinator: Arc<IngestCoordinator>,
    /// What to time, until it has been.
    pub(crate) latency: Option<(CommitDurabilityKind, Instant)>,
    /// Filled at application, for the commit timing diagnostics.
    pub(crate) applied_at: Option<Arc<OnceLock<Instant>>>,
}

impl CommitRelease {
    fn record_latency(&mut self) {
        if let Some((kind, started)) = self.latency.take() {
            let elapsed = started.elapsed();
            self.diagnostics
                .record(|metrics| metrics.record_commit_latency(kind, elapsed));
        }
    }
}

impl CommitObserver for CommitRelease {
    fn applied(&self) {
        if let Some(applied_at) = &self.applied_at {
            let _ = applied_at.set(Instant::now());
        }
    }

    fn answered(&mut self, response: &RuntimeResponse) {
        match response {
            RuntimeResponse::TransactionApplied {
                write_stall_hint, ..
            } => self.coordinator.note_write_stall_hint(*write_stall_hint),
            RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            } => self
                .diagnostics
                .record_write_admission_rejection(WriteAdmissionRejection::Commit),
            _ => {}
        }
    }

    fn abandoned(&mut self) {
        self.record_latency();
        self.guard = None;
    }
}

impl Drop for CommitRelease {
    fn drop(&mut self) {
        let _ = self.pins.unregister(self.snapshot_id);
        self.diagnostics.record_snapshot_unregister();
        self.record_latency();
    }
}

/// How to read the response of one commit.
pub(crate) struct ExpectedCommit {
    /// `None` for a commit that only syncs the WAL.
    pub(crate) op_count: Option<usize>,
    pub(crate) start_sequence: u64,
    pub(crate) family: u32,
}

impl ExpectedCommit {
    pub(crate) fn outcome(&self, response: MidgeResult<RuntimeResponse>) -> MidgeResult<u64> {
        let result = response.and_then(|response| match response {
            RuntimeResponse::TransactionApplied {
                last_sequence,
                op_count,
                ..
            } => match self.op_count {
                Some(expected) if expected != op_count => Err(MidgeError::Internal(format!(
                    "Batch op count mismatch: expected {expected}, got {op_count}"
                ))),
                _ => Ok(last_sequence),
            },
            RuntimeResponse::Ok { .. } if self.op_count.is_none() => Ok(self.start_sequence),
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to a commit".to_string(),
            )),
        });
        result.map_err(|error| super::transaction::name_family(error, self.family))
    }
}

/// A commit made with [`Transaction::submit`](crate::Transaction::submit).
///
/// The engine finishes the commit, its durability step included, whether or
/// not this handle is ever asked. Dropping it cancels nothing.
#[must_use = "the commit's outcome is only available from its handle"]
pub struct CommitHandle {
    state: State,
}

enum State {
    Open {
        response_rx: Receiver<RuntimeResponse>,
        expected: ExpectedCommit,
        has_writes: bool,
    },
    Done(MidgeResult<u64>),
}

impl CommitHandle {
    pub(crate) fn done(result: MidgeResult<u64>) -> Self {
        Self {
            state: State::Done(result),
        }
    }

    pub(crate) fn open(sent: SentCommit, expected: ExpectedCommit) -> Self {
        Self {
            state: State::Open {
                has_writes: sent.has_writes,
                response_rx: sent.response_rx,
                expected,
            },
        }
    }

    /// The commit's sequence or error, or `None` while it is still open.
    ///
    /// The sequence is the one
    /// [`Transaction::commit_with_sequence`](crate::Transaction::commit_with_sequence)
    /// returns, and the errors are those of
    /// [`Transaction::commit`](crate::Transaction::commit). Asking again gives
    /// the same answer.
    pub fn try_result(&mut self) -> Option<MidgeResult<u64>> {
        self.wait(Duration::ZERO)
    }

    /// Like [`Self::try_result`], but wait up to `timeout` first. A `None`
    /// says nothing about the commit, which stays open.
    pub fn wait(&mut self, timeout: Duration) -> Option<MidgeResult<u64>> {
        if let State::Open {
            response_rx,
            expected,
            has_writes,
        } = &self.state
        {
            let response = match response_rx.recv_timeout(timeout) {
                Ok(response) => Ok(response),
                Err(RecvTimeoutError::Timeout) => return None,
                Err(RecvTimeoutError::Disconnected) => {
                    Err(cntryl_midge_core::common::error::classify_commit_error(
                        MidgeError::Internal("the commit's response was lost".to_string()),
                        !has_writes,
                    ))
                }
            };
            self.state = State::Done(expected.outcome(response));
        }
        match &self.state {
            State::Done(Ok(sequence)) => Some(Ok(*sequence)),
            State::Done(Err(error)) => Some(Err(error.replay())),
            State::Open { .. } => None,
        }
    }
}

impl std::fmt::Debug for CommitHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let answered = matches!(self.state, State::Done(_));
        formatter
            .debug_struct("CommitHandle")
            .field("answered", &answered)
            .finish_non_exhaustive()
    }
}
