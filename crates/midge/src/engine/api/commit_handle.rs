//! Commits that the engine owns until it answers them.

use crate::diagnostics::{RuntimeDiagnostics, WriteAdmissionRejection};
use crate::engine::ingest::IngestCoordinator;
use crate::runtime::snapshot_pins::SnapshotPinRegistry;
use crate::runtime::{
    AnswerNotice, CommitObserver, RuntimeResponse, RuntimeTransactionGuard, SentCommit,
};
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
    /// The span of a submitted commit, which ends with its answer.
    pub(crate) span: Option<CommitSpan>,
}

/// A `midge.commit` span that outlives the call that made it.
pub(crate) struct CommitSpan {
    span: tracing::Span,
    /// The answer also says that the WAL was synced.
    syncs: bool,
}

impl CommitSpan {
    pub(crate) fn new(span: tracing::Span, syncs: bool) -> Self {
        Self { span, syncs }
    }

    /// Run `work` with the subscriber that made the span as the default.
    ///
    /// The engine's threads may have another one or none. An event would go
    /// to the wrong one, and `tracing_subscriber` closes a span's parent
    /// through the default, which panics if that never saw the parent.
    fn in_subscriber(span: &tracing::Span, work: impl FnOnce()) {
        match span.with_subscriber(|(_, dispatch)| dispatch.clone()) {
            Some(dispatch) => tracing::dispatcher::with_default(&dispatch, work),
            None => work(),
        }
    }

    fn record(&self, response: &RuntimeResponse) {
        Self::in_subscriber(&self.span, || match response {
            RuntimeResponse::Error { error, .. } => {
                cntryl_midge_core::telemetry::spans::record_failure(&self.span, error);
            }
            _ if self.syncs => {
                tracing::event!(name: "midge.wal.fsync", parent: &self.span, tracing::Level::INFO, {});
            }
            _ => {}
        });
    }
}

impl Drop for CommitSpan {
    fn drop(&mut self) {
        let span = std::mem::replace(&mut self.span, tracing::Span::none());
        match span.with_subscriber(|(_, dispatch)| dispatch.clone()) {
            Some(dispatch) => tracing::dispatcher::with_default(&dispatch, || drop(span)),
            None => drop(span),
        }
    }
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
        if let Some(span) = self.span.take() {
            span.record(response);
        }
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
    /// `None` for a commit that was answered by the time it was submitted.
    notice: Option<AnswerNotice>,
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
            notice: None,
        }
    }

    pub(crate) fn open(sent: SentCommit, expected: ExpectedCommit) -> Self {
        Self {
            state: State::Open {
                has_writes: sent.has_writes,
                response_rx: sent.response_rx,
                expected,
            },
            notice: sent.notice,
        }
    }

    /// Call `notify` once, as soon as [`Self::try_result`] has the answer.
    ///
    /// This lets one thread wait for many commits and for other work: `notify`
    /// can send a message or wake the thread, which then asks the handle. It
    /// is also called for a commit that failed or was cut off by a shutdown,
    /// and it does not need the handle to be kept. If the answer is already
    /// there, `notify` runs at once, here or on the engine's thread.
    /// Registering again replaces a `notify` that has not run.
    ///
    /// `notify` usually runs on the thread that serves the whole engine, so it
    /// must return quickly and must not call the engine, which could then wait
    /// for itself. A panic in it is caught there and logged, but one on this
    /// thread reaches the caller.
    pub fn on_answer(&self, notify: impl FnOnce() + Send + 'static) {
        match &self.notice {
            Some(notice) => notice.register(Box::new(notify)),
            None => notify(),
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
