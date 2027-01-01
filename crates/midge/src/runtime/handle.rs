//! Runtime request handle and synchronous request APIs.

use super::lifecycle::{ShutdownState, ShutdownTerminal};
use super::pending_commit::{PendingCommit, SubmittedSlot};
use super::{
    next_request_id, snapshot_cache, snapshot_pins, ResponseRouter, RuntimeLifecycle,
    RuntimeLifecycleState, RuntimeMsg, RuntimeResponse, RuntimeTransactionGuard,
    SpilledTransactionSubmission, TransactionSubmission,
};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::common::{WriteStall, WriteStallReason};
use cntryl_midge_durability::selection::remote::CloudReadLease;
use crossbeam::channel::Sender;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

const WRITE_STALL_STATUS_TIMEOUT: Duration = Duration::from_millis(250);

#[cfg(test)]
#[path = "handle/read_authority_tests.rs"]
mod read_authority_tests;
#[cfg(test)]
#[path = "handle/write_admission_tests.rs"]
mod write_admission_tests;

/// Handle for submitting work to the runtime.
///
/// Maintainer:
/// - Route responses by `request_id` using `ResponseRouter`.
/// - Use per-request channels (bounded(1)) created via `ResponseRouter::register`.
/// - Never use a single shared `response_rx`.
/// - `RuntimeHandle` MUST be thread-safe and support concurrent callers.
#[derive(Clone)]
pub struct RuntimeHandle {
    pub(crate) write_admission: Arc<super::write_admission::WriteAdmission>,
    pub(crate) msg_tx: Sender<RuntimeMsg>,
    pub(super) router: Arc<ResponseRouter>,
    /// Lock-free snapshot cache for read-path bypass.
    ///
    /// Allows `begin_tx` to capture a read snapshot without event loop round-trip.
    pub(crate) snapshot_cache: Arc<snapshot_cache::SnapshotCache>,
    /// Concurrent snapshot pins observed by GC and compaction.
    pub(crate) snapshot_pins: Arc<snapshot_pins::SnapshotPinRegistry>,
    /// Per-runtime read-path diagnostics shared with the event loop and
    /// read resources.
    pub(crate) diagnostics: Arc<crate::diagnostics::RuntimeDiagnostics>,
    /// Latest nonblocking durability snapshot published by the event loop.
    pub(crate) durability_frontiers: Arc<crate::runtime::frontiers::ObservedDurabilityFrontiers>,
    /// Latest nonblocking pending-upload gauge published by the event loop.
    pub(crate) pending_cloud_uploads: Arc<crate::runtime::frontiers::ObservedPendingCloudUploads>,
    /// Shared local disk admission for transaction spill runs.
    /// Remote SST retention ends when this cloud holder loses its lease. Local
    /// snapshot pins cannot retain files against a successor elsewhere.
    pub(super) read_authority: Option<CloudReadLease>,
    pub(crate) lifecycle: Arc<RuntimeLifecycle>,
    pub(super) runtime_response_timeout: Duration,
}

/// A commit the runtime took, and where its response arrives.
pub(crate) struct SentCommit {
    pub(crate) response_rx: crossbeam::channel::Receiver<RuntimeResponse>,
    request_id: u64,
    kind: &'static str,
    deadline: OperationDeadline,
    pub(crate) has_writes: bool,
    /// Set for a submitted commit.
    pub(crate) notice: Option<super::AnswerNotice>,
}

impl RuntimeHandle {
    fn map_submission_error(
        &self,
        error: crossbeam::channel::TrySendError<RuntimeMsg>,
    ) -> MidgeError {
        match error {
            crossbeam::channel::TrySendError::Full(message) => {
                if matches!(
                    message,
                    RuntimeMsg::ApplyTransaction { .. }
                        | RuntimeMsg::ApplySpilledTransaction { .. }
                ) {
                    self.diagnostics.record_write_admission_rejection(
                        crate::diagnostics::WriteAdmissionRejection::Queue,
                    );
                }
                drop(message);
                MidgeError::write_stall(
                    WriteStallReason::QueueFull,
                    "runtime request queue is full".to_string(),
                )
            }
            crossbeam::channel::TrySendError::Disconnected(message) => {
                drop(message);
                MidgeError::Internal("Runtime channel closed".to_string())
            }
        }
    }

    /// Whether `MIDGE_DEBUG_WAIT` diagnostics are enabled.
    ///
    /// Read once rather than per request; this sits on the synchronous request
    /// path.
    fn debug_waits_enabled() -> bool {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ENABLED.get_or_init(|| std::env::var_os("MIDGE_DEBUG_WAIT").is_some())
    }

    fn response_timeout_error(
        request_kind: &'static str,
        request_id: u64,
        timeout: Duration,
    ) -> MidgeError {
        MidgeError::Timeout(format!(
            "runtime request {request_kind} request_id={request_id} exceeded response timeout {timeout:?}"
        ))
    }

    pub(crate) fn ensure_open(&self) -> MidgeResult<()> {
        self.lifecycle.ensure_open()
    }

    pub(crate) fn is_open(&self) -> bool {
        self.lifecycle.state() == RuntimeLifecycleState::Open
    }

    #[cfg(feature = "internal-testing")]
    pub(crate) fn read_path_diagnostics_snapshot(
        &self,
    ) -> crate::diagnostics::ReadPathDiagnosticsSnapshot {
        self.diagnostics.snapshot()
    }

    pub(crate) fn acquire_transaction_guard(&self) -> MidgeResult<RuntimeTransactionGuard> {
        let guard = self.lifecycle.acquire()?;
        self.ensure_read_authority()?;
        Ok(guard)
    }

    pub(crate) fn ensure_read_authority(&self) -> MidgeResult<()> {
        self.lifecycle.ensure_readable()?;
        self.read_authority
            .as_ref()
            .map_or(Ok(()), CloudReadLease::check)
    }

    /// Recheck after blocking I/O, including failed reads: a successor may have
    /// reclaimed a file while this operation was in flight.
    pub(crate) fn read_with_authority<T>(
        &self,
        read: impl FnOnce() -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        self.ensure_read_authority()?;
        let result = read();
        self.ensure_read_authority()?;
        result
    }
    pub(crate) fn begin_snapshot_acquisition(
        &self,
        sequence_floor: u64,
    ) -> snapshot_pins::SnapshotAcquisitionGuard<'_> {
        self.snapshot_pins.begin_acquisition(sequence_floor)
    }

    pub(crate) fn register_snapshot_pin_while_acquiring(
        &self,
        snapshot_id: u64,
        sequence: u64,
        reader: &std::sync::Arc<crate::runtime::read_snapshot::SnapshotCell>,
    ) -> bool {
        self.snapshot_pins
            .register_reader_while_acquired(snapshot_id, sequence, reader)
    }

    pub(crate) fn unregister_snapshot_pin(&self, snapshot_id: u64) -> bool {
        self.snapshot_pins.unregister(snapshot_id)
    }

    /// Submit a message to the runtime (fire-and-forget).
    ///
    /// For messages that expect a response, prefer `send_and_wait`.
    pub fn send(&self, msg: RuntimeMsg) -> MidgeResult<()> {
        let submission_guard = self.lifecycle.begin_submission()?;
        let result = self
            .msg_tx
            .try_send(msg)
            .map_err(|error| self.map_submission_error(error));
        drop(submission_guard);
        result
    }

    /// Release an online-verification barrier even after lifecycle closing begins.
    ///
    /// Shutdown is deferred behind this token, so this narrow control path must
    /// bypass ordinary submission rejection or the runtime and its lease could
    /// never reach a quiescent state.
    pub(crate) fn release_storage_verification_barrier(&self, token: u64) -> MidgeResult<()> {
        let request_id = next_request_id()?;
        let msg = RuntimeMsg::EndStorageVerification { request_id, token };
        let msg_kind = msg.kind_name();
        let deadline = OperationDeadline::from_budget(self.runtime_response_timeout);
        let response_rx = self.router.register(request_id, msg_kind);
        match self.msg_tx.send_timeout(msg, deadline.remaining()) {
            Ok(()) => {}
            Err(crossbeam::channel::SendTimeoutError::Timeout(_)) => {
                self.router.cancel(request_id);
                return Err(Self::response_timeout_error(
                    msg_kind,
                    request_id,
                    self.runtime_response_timeout,
                ));
            }
            Err(crossbeam::channel::SendTimeoutError::Disconnected(_)) => {
                self.router.cancel(request_id);
                return Err(MidgeError::Internal(
                    "runtime channel closed before verification barrier release".to_string(),
                ));
            }
        }

        match response_rx.recv_timeout(deadline.remaining()) {
            Ok(RuntimeResponse::Ok { .. }) => Ok(()),
            Ok(RuntimeResponse::Error { error, .. }) => Err(error),
            Ok(other) => Err(MidgeError::Internal(format!(
                "unexpected verification barrier release response: {other:?}"
            ))),
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                if self
                    .router
                    .abandon(request_id, self.runtime_response_timeout)
                {
                    Err(Self::response_timeout_error(
                        msg_kind,
                        request_id,
                        self.runtime_response_timeout,
                    ))
                } else {
                    let response = response_rx.recv().map_err(|_| {
                        MidgeError::Internal(
                            "runtime response channel closed while completion owned verification barrier release"
                                .to_string(),
                        )
                    })?;
                    match response {
                        RuntimeResponse::Ok { .. } => Ok(()),
                        RuntimeResponse::Error { error, .. } => Err(error),
                        other => Err(MidgeError::Internal(format!(
                            "unexpected verification barrier release response: {other:?}"
                        ))),
                    }
                }
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                self.router.cancel(request_id);
                Err(MidgeError::Internal(
                    "runtime response channel closed during verification barrier release"
                        .to_string(),
                ))
            }
        }
    }

    /// Submit a message and wait synchronously for its response.
    ///
    /// The `RuntimeMsg` MUST carry a `request_id`. Use `next_request_id()` when
    /// constructing such messages. The wait is bounded by the runtime response
    /// timeout configured when the Engine was opened.
    pub fn send_and_wait(&self, msg: RuntimeMsg) -> MidgeResult<RuntimeResponse> {
        let request_id = msg.request_id().ok_or_else(|| {
            MidgeError::Internal(
                "send_and_wait called with message that has no request_id (e.g. Shutdown)"
                    .to_string(),
            )
        })?;
        let msg_kind = msg.kind_name();
        self.send_and_wait_with_timeout(msg, self.runtime_response_timeout, true)?
            .ok_or_else(|| {
                Self::response_timeout_error(msg_kind, request_id, self.runtime_response_timeout)
            })
    }

    /// A submitted DDL request can commit after its caller stops waiting.
    /// Queue-admission errors and runtime-reported rejections stay definite.
    pub(crate) fn send_ddl_and_wait(&self, msg: RuntimeMsg) -> MidgeResult<RuntimeResponse> {
        debug_assert!(matches!(
            msg,
            RuntimeMsg::ManifestCreateColumnFamily { .. }
                | RuntimeMsg::ManifestDropColumnFamily { .. }
        ));
        let request_id = msg.request_id().ok_or_else(|| {
            MidgeError::Internal("DDL request submitted without a request_id".to_string())
        })?;
        let kind = msg.kind_name();
        self.send_and_wait_with_timeout(msg, self.runtime_response_timeout, true)?
            .ok_or_else(|| {
                MidgeError::OutcomeUnknown(format!(
                    "{kind} request_id={request_id} may have committed after its response deadline; reconcile the column-family catalog before retrying"
                ))
            })
    }

    /// Submit a message and wait up to `timeout` for its response.
    ///
    /// Returns `Ok(None)` on timeout. In that case, the pending response slot
    /// becomes a bounded diagnostic tombstone for any late response.
    pub fn send_and_wait_timeout(
        &self,
        msg: RuntimeMsg,
        timeout: std::time::Duration,
    ) -> MidgeResult<Option<RuntimeResponse>> {
        self.send_and_wait_with_timeout(msg, timeout, false)
    }

    /// [`Self::send_and_wait_timeout`] for a request that waits for room in a
    /// full queue, within `timeout`, instead of reporting `WriteStall`.
    pub(crate) fn send_queued_and_wait(
        &self,
        mut msg: RuntimeMsg,
        timeout: Duration,
    ) -> MidgeResult<Option<RuntimeResponse>> {
        /// How long one attempt holds back a starting shutdown.
        const SEND_SLICE: Duration = Duration::from_millis(10);

        let deadline = OperationDeadline::from_budget(timeout);
        let request_id = msg.request_id().ok_or_else(|| {
            MidgeError::Internal("runtime request submitted without a request_id".to_string())
        })?;
        let response_rx = self.router.register_with_deadline(
            request_id,
            msg.kind_name(),
            std::time::Instant::now(),
            deadline,
        );
        loop {
            let sent = self.lifecycle.begin_submission().and_then(|_guard| {
                match self
                    .msg_tx
                    .send_timeout(msg, deadline.remaining().min(SEND_SLICE))
                {
                    Ok(()) => Ok(None),
                    Err(crossbeam::channel::SendTimeoutError::Timeout(unsent)) => Ok(Some(unsent)),
                    Err(crossbeam::channel::SendTimeoutError::Disconnected(_)) => {
                        Err(MidgeError::Internal("Runtime channel closed".to_string()))
                    }
                }
            });
            match sent {
                Ok(None) => break,
                Ok(Some(unsent)) if !deadline.is_expired() => msg = unsent,
                Ok(Some(_)) => {
                    self.router.cancel(request_id);
                    return Ok(None);
                }
                Err(error) => {
                    self.router.cancel(request_id);
                    return Err(error);
                }
            }
        }
        match response_rx.recv_timeout(deadline.remaining()) {
            Ok(response) => Ok(Some(response)),
            Err(crossbeam::channel::RecvTimeoutError::Timeout)
                if self.router.abandon(request_id, timeout) =>
            {
                Ok(None)
            }
            Err(_) => response_rx
                .recv()
                .map(Some)
                .map_err(|_| MidgeError::Internal("Response channel closed".to_string())),
        }
    }

    fn send_and_wait_with_timeout(
        &self,
        msg: RuntimeMsg,
        timeout: Duration,
        emit_debug_waits: bool,
    ) -> MidgeResult<Option<RuntimeResponse>> {
        let started_at = std::time::Instant::now();
        let deadline = OperationDeadline::from_start(started_at, timeout);
        let submission_guard = self.lifecycle.begin_submission()?;
        let request_id = msg.request_id().ok_or_else(|| {
            MidgeError::Internal(
                "runtime request submitted without a request_id (e.g. Shutdown)".to_string(),
            )
        })?;
        let msg_kind = msg.kind_name();

        // Register for the response before sending the request.
        let rx = self
            .router
            .register_with_deadline(request_id, msg_kind, started_at, deadline);

        // Deliberately non-blocking, unlike the shutdown and verification-barrier
        // paths which spend their deadline on the send. A full queue here means
        // the runtime is already saturated, and this is the hot write path: a
        // caller is better served by immediate `WriteStall` backpressure it can
        // react to than by silently spending its response budget queueing.
        if let Err(error) = self.msg_tx.try_send(msg) {
            self.router.cancel(request_id);
            return Err(self.map_submission_error(error));
        }
        drop(submission_guard);

        let debug_waits = emit_debug_waits && Self::debug_waits_enabled();
        loop {
            let remaining = deadline.remaining();
            let wait_for = if debug_waits {
                remaining.min(Duration::from_secs(2))
            } else {
                remaining
            };
            match rx.recv_timeout(wait_for) {
                Ok(resp) => return Ok(Some(resp)),
                Err(crossbeam::channel::RecvTimeoutError::Timeout) if deadline.is_expired() => {
                    if self.router.abandon(request_id, timeout) {
                        return Ok(None);
                    }
                    return rx.recv().map(Some).map_err(|_| {
                        MidgeError::Internal(
                            "Response channel closed while completion owned the request"
                                .to_string(),
                        )
                    });
                }
                Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                    tracing::debug!(
                        request_id,
                        kind = msg_kind,
                        waited = ?started_at.elapsed(),
                        "still waiting for runtime response"
                    );
                }
                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                    self.router.cancel(request_id);
                    return Err(MidgeError::Internal("Response channel closed".to_string()));
                }
            }
        }
    }

    /// Request runtime shutdown and wait no longer than `timeout` for the
    /// final durability result.
    ///
    /// A successful cloud-backed shutdown seals and publishes the active WAL,
    /// checkpoints non-empty memtables through SST/manifest publication, and
    /// conservatively retires covered WAL authority. Any checkpoint failure is
    /// returned while the WAL is retained for recovery. After a panic of the
    /// event loop none of this ran, so every call returns an error.
    pub fn shutdown(&self, timeout: Duration) -> MidgeResult<()> {
        let deadline = OperationDeadline::from_budget(timeout);

        {
            let shutdown = self
                .lifecycle
                .shutdown
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // A panic settles the result while transactions can still be open,
            // and they keep the engine's resources in use.
            if let ShutdownState::Terminal(terminal) = &*shutdown {
                if self.lifecycle.active_transaction_count() == 0 {
                    return terminal.replay();
                }
            }
        }

        self.lifecycle.begin_shutdown();
        let active_transactions = self.lifecycle.active_transaction_count();
        if active_transactions != 0 {
            // Commits that wait for room are among them; answer those now.
            let _ = self
                .msg_tx
                .send_timeout(RuntimeMsg::RefuseParkedCommits, deadline.remaining());
            return Err(MidgeError::Busy(format!(
                "{active_transactions} transaction(s) are still active"
            )));
        }

        loop {
            let mut shutdown = self
                .lifecycle
                .shutdown
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &*shutdown {
                ShutdownState::Terminal(terminal) => return terminal.replay(),
                ShutdownState::Idle => {
                    if self.lifecycle.state() == RuntimeLifecycleState::Closed
                        || !self.lifecycle.running.load(Ordering::Acquire)
                    {
                        *shutdown = ShutdownState::Terminal(ShutdownTerminal::Success);
                        self.lifecycle.shutdown.changed.notify_all();
                        self.lifecycle.mark_closed();
                        return Ok(());
                    }
                    *shutdown = ShutdownState::Sending;
                    drop(shutdown);
                    return self.send_shutdown_request(&deadline);
                }
                ShutdownState::Ready { .. } => {
                    let previous = std::mem::replace(&mut *shutdown, ShutdownState::Idle);
                    let ShutdownState::Ready {
                        request_id,
                        response_rx,
                    } = previous
                    else {
                        unreachable!("matched an available shutdown response receiver")
                    };
                    *shutdown = ShutdownState::Receiving { request_id };
                    drop(shutdown);
                    return self.receive_shutdown_response(request_id, response_rx, &deadline);
                }
                ShutdownState::ResponseDisconnected => {
                    drop(shutdown);
                    return self.wait_for_shutdown_stop(&deadline);
                }
                ShutdownState::Sending | ShutdownState::Receiving { .. } => {
                    let remaining = deadline.remaining();
                    if remaining.is_zero() {
                        return Err(Self::shutdown_ack_timeout());
                    }
                    let (next_shutdown, _) = self
                        .lifecycle
                        .shutdown
                        .changed
                        .wait_timeout(shutdown, remaining)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    drop(next_shutdown);
                }
            }
        }
    }

    fn send_shutdown_request(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        let request_id = match next_request_id() {
            Ok(request_id) => request_id,
            Err(error) => {
                self.reset_shutdown_sender();
                return Err(error);
            }
        };
        let msg = RuntimeMsg::ShutdownWithResponse { request_id };
        let response_rx = self.router.register(request_id, msg.kind_name());
        match self.msg_tx.send_timeout(msg, deadline.remaining()) {
            Ok(()) => {
                let mut shutdown = self
                    .lifecycle
                    .shutdown
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let ShutdownState::Terminal(terminal) = &*shutdown {
                    self.router.cancel(request_id);
                    return terminal.replay();
                }
                *shutdown = ShutdownState::Receiving { request_id };
                drop(shutdown);
                self.receive_shutdown_response(request_id, response_rx, deadline)
            }
            Err(crossbeam::channel::SendTimeoutError::Timeout(_)) => {
                self.router.cancel(request_id);
                self.reset_shutdown_sender();
                Err(MidgeError::Timeout(
                    "runtime shutdown request queue remained full until deadline".to_string(),
                ))
            }
            Err(crossbeam::channel::SendTimeoutError::Disconnected(_)) => {
                self.router.cancel(request_id);
                self.mark_shutdown_response_disconnected();
                self.wait_for_shutdown_stop(deadline)
            }
        }
    }

    fn receive_shutdown_response(
        &self,
        request_id: u64,
        response_rx: crossbeam::channel::Receiver<RuntimeResponse>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        match response_rx.recv_timeout(deadline.remaining()) {
            Ok(response) => self.publish_shutdown_terminal(Self::shutdown_terminal(response)),
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                if !self.lifecycle.running.load(Ordering::Acquire) {
                    if let Ok(response) = response_rx.try_recv() {
                        return self.publish_shutdown_terminal(Self::shutdown_terminal(response));
                    }
                    self.router.cancel(request_id);
                    return self.publish_shutdown_terminal(ShutdownTerminal::Success);
                }
                let mut shutdown = self
                    .lifecycle
                    .shutdown
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let ShutdownState::Terminal(terminal) = &*shutdown {
                    self.router.cancel(request_id);
                    return terminal.replay();
                }
                debug_assert!(matches!(
                    &*shutdown,
                    ShutdownState::Receiving {
                        request_id: active_request_id
                    } if *active_request_id == request_id
                ));
                *shutdown = ShutdownState::Ready {
                    request_id,
                    response_rx,
                };
                self.lifecycle.shutdown.changed.notify_all();
                Err(Self::shutdown_ack_timeout())
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                self.mark_shutdown_response_disconnected();
                self.wait_for_shutdown_stop(deadline)
            }
        }
    }

    fn wait_for_shutdown_stop(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        if self.lifecycle.wait_until_stopped(deadline.remaining()) {
            self.publish_shutdown_terminal(ShutdownTerminal::Success)
        } else {
            Err(MidgeError::Timeout(
                "runtime response channel closed before worker termination".to_string(),
            ))
        }
    }

    fn publish_shutdown_terminal(&self, terminal: ShutdownTerminal) -> MidgeResult<()> {
        let mut shutdown = self
            .lifecycle
            .shutdown
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let ShutdownState::Terminal(existing) = &*shutdown {
            return existing.replay();
        }
        let result = terminal.replay();
        *shutdown = ShutdownState::Terminal(terminal);
        self.lifecycle.shutdown.changed.notify_all();
        result
    }

    fn reset_shutdown_sender(&self) {
        let mut shutdown = self
            .lifecycle
            .shutdown
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*shutdown, ShutdownState::Terminal(_)) {
            *shutdown = ShutdownState::Idle;
        }
        self.lifecycle.shutdown.changed.notify_all();
    }

    fn mark_shutdown_response_disconnected(&self) {
        let mut shutdown = self
            .lifecycle
            .shutdown
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*shutdown, ShutdownState::Terminal(_)) {
            *shutdown = ShutdownState::ResponseDisconnected;
        }
        self.lifecycle.shutdown.changed.notify_all();
    }

    fn shutdown_ack_timeout() -> MidgeError {
        MidgeError::Timeout("runtime did not acknowledge shutdown before deadline".to_string())
    }

    fn shutdown_terminal(response: RuntimeResponse) -> ShutdownTerminal {
        match response {
            RuntimeResponse::Ok { .. } => ShutdownTerminal::Success,
            RuntimeResponse::Error { error, .. } => ShutdownTerminal::Error(error),
            other => ShutdownTerminal::Error(MidgeError::Internal(format!(
                "Unexpected response to shutdown: {other:?}"
            ))),
        }
    }

    #[cfg(test)]
    pub(crate) fn send_apply_transaction_and_wait(
        &self,
        request_id: u64,
        submission: TransactionSubmission,
    ) -> MidgeResult<RuntimeResponse> {
        self.wait_commit(&self.send_apply_transaction(request_id, submission, None)?)
    }

    pub(crate) fn submitted_slot(&self) -> Option<SubmittedSlot> {
        self.router.submitted_slot()
    }

    pub(crate) fn send_apply_transaction(
        &self,
        request_id: u64,
        submission: TransactionSubmission,
        commit: Option<PendingCommit>,
    ) -> MidgeResult<SentCommit> {
        let started = std::time::Instant::now();
        let (deadline, admission) = self.commit_deadlines(started, submission.admission_timeout);
        // A submitted commit never makes its caller sleep.
        if !commit.as_ref().is_some_and(PendingCommit::is_submitted) {
            self.slow_write_admission(
                submission
                    .ops
                    .iter()
                    .map(super::transaction_spill::op_cf_id),
                &deadline,
            )?;
        }
        let has_writes = !submission.ops.is_empty();
        #[cfg(feature = "otel")]
        let caller_span = submission.ops.first().map_or_else(
            cntryl_midge_core::telemetry::CallerSpan::default,
            |op| {
                cntryl_midge_core::telemetry::CallerSpan::capture_for_family(
                    super::transaction_spill::op_cf_id(op),
                )
            },
        );
        #[cfg(not(feature = "otel"))]
        let caller_span = cntryl_midge_core::telemetry::CallerSpan::default();
        let message = RuntimeMsg::ApplyTransaction {
            request_id,
            ops: submission.ops,
            charge: submission.charge,
            assertions: submission.assertions,
            durability_policy: submission.durability_policy,
            start_sequence: submission.start_sequence,
            conflict_policy: submission.conflict_policy,
            response_tx: None,
            caller_span,
        };
        self.submit_transaction(message, started, deadline, admission, has_writes, commit)
    }

    pub(crate) fn send_spilled_transaction(
        &self,
        request_id: u64,
        submission: SpilledTransactionSubmission,
        commit: Option<PendingCommit>,
    ) -> MidgeResult<SentCommit> {
        let started = std::time::Instant::now();
        let (deadline, admission) = self.commit_deadlines(started, submission.admission_timeout);
        let submitted = commit.as_ref().is_some_and(PendingCommit::is_submitted);
        if self.write_admission.enabled() && !submitted {
            self.slow_write_admission(submission.source.touched_cf_ids()?, &deadline)?;
        }
        let has_writes = !submission.source.is_empty();
        let message = RuntimeMsg::ApplySpilledTransaction {
            request_id,
            source: submission.source,
            assertions: submission.assertions,
            durability_policy: submission.durability_policy,
            start_sequence: submission.start_sequence,
            conflict_policy: submission.conflict_policy,
            response_tx: None,
            caller_span: submission.caller_span,
        };
        self.submit_transaction(message, started, deadline, admission, has_writes, commit)
    }

    #[cfg(test)]
    pub(crate) fn send_spilled_transaction_and_wait(
        &self,
        request_id: u64,
        submission: SpilledTransactionSubmission,
    ) -> MidgeResult<RuntimeResponse> {
        self.wait_commit(&self.send_spilled_transaction(request_id, submission, None)?)
    }

    /// Sync the local WAL for a commit without writes, answered later.
    pub(crate) fn send_commit_sync(
        &self,
        request_id: u64,
        commit: PendingCommit,
    ) -> MidgeResult<SentCommit> {
        let started = std::time::Instant::now();
        let (deadline, _) = self.commit_deadlines(started, None);
        let message = RuntimeMsg::WalSync { request_id };
        self.submit_transaction(message, started, deadline, None, false, Some(commit))
    }

    /// Wait for a commit's response. A commit that times out stays in the
    /// engine.
    pub(crate) fn wait_commit(&self, sent: &SentCommit) -> MidgeResult<RuntimeResponse> {
        use crossbeam::channel::RecvTimeoutError;
        let closed = || MidgeError::Internal("Response channel closed".to_string());
        let budget = sent.deadline.remaining();
        let mut deadline = sent.deadline;
        loop {
            match sent.response_rx.recv_timeout(deadline.remaining()) {
                Ok(response) => return Ok(response),
                Err(RecvTimeoutError::Disconnected) => return Err(closed()),
                Err(RecvTimeoutError::Timeout) => {}
            }
            // The confirmation that follows application has its own time.
            match self.router.confirmation_deadline(sent.request_id) {
                Some(later) if !later.is_expired() => deadline = later,
                _ => break,
            }
        }
        if self.router.abandon(sent.request_id, budget) {
            return Err(cntryl_midge_core::common::error::classify_commit_error(
                Self::response_timeout_error(sent.kind, sent.request_id, budget),
                !sent.has_writes,
            ));
        }
        // The response is already on its way.
        sent.response_rx.recv().map_err(|_| closed())
    }

    /// When a commit's response is due, and until when it may wait for room.
    /// A commit that may wait gets the response budget on top of the wait, so
    /// that a refusal at its admission deadline still reaches it.
    fn commit_deadlines(
        &self,
        started: std::time::Instant,
        admission_timeout: Option<Duration>,
    ) -> (OperationDeadline, Option<OperationDeadline>) {
        let budget = admission_timeout.map_or(self.runtime_response_timeout, |timeout| {
            timeout.saturating_add(self.runtime_response_timeout)
        });
        (
            OperationDeadline::from_start(started, budget),
            admission_timeout.map(|timeout| OperationDeadline::from_start(started, timeout)),
        )
    }

    /// Queue a commit. A full queue refuses one that did not ask to wait, and
    /// holds the others until their admission deadline.
    fn queue_commit(
        &self,
        mut message: RuntimeMsg,
        admission: Option<OperationDeadline>,
    ) -> MidgeResult<()> {
        const SEND_SLICE: Duration = Duration::from_millis(100);
        loop {
            // Shutdown waits for this guard, so hold it for one slice only.
            let guard = self.lifecycle.begin_submission()?;
            let wait = admission.map_or(Duration::ZERO, |deadline| {
                deadline.remaining().min(SEND_SLICE)
            });
            let sent = if wait.is_zero() {
                self.msg_tx.try_send(message)
            } else {
                self.msg_tx
                    .send_timeout(message, wait)
                    .map_err(|error| match error {
                        crossbeam::channel::SendTimeoutError::Timeout(unsent) => {
                            crossbeam::channel::TrySendError::Full(unsent)
                        }
                        crossbeam::channel::SendTimeoutError::Disconnected(unsent) => {
                            crossbeam::channel::TrySendError::Disconnected(unsent)
                        }
                    })
            };
            drop(guard);
            match sent {
                Ok(()) => return Ok(()),
                Err(crossbeam::channel::TrySendError::Full(unsent))
                    if admission.is_some_and(|deadline| !deadline.is_expired()) =>
                {
                    message = unsent;
                }
                Err(error) => return Err(self.map_submission_error(error)),
            }
        }
    }

    /// A refused submission has no effects. Once the queue accepts it, the
    /// runtime owns completion even if the caller's response deadline expires.
    fn submit_transaction(
        &self,
        message: RuntimeMsg,
        started: std::time::Instant,
        deadline: OperationDeadline,
        admission: Option<OperationDeadline>,
        has_writes: bool,
        commit: Option<PendingCommit>,
    ) -> MidgeResult<SentCommit> {
        let request_id = message.request_id().ok_or_else(|| {
            MidgeError::Internal("transaction submission missing request ID".into())
        })?;
        let kind = message.kind_name();
        let response_rx = self
            .router
            .register_with_deadline(request_id, kind, started, deadline);
        if let Some(admission) = admission {
            self.router.set_admission_deadline(request_id, admission);
        }
        let mut wait_for_queue = admission;
        let notice = commit.as_ref().and_then(PendingCommit::notice);
        if let Some(commit) = commit {
            if commit.is_submitted() {
                wait_for_queue = None;
            }
            self.router.set_commit(request_id, commit);
        }
        if let Err(error) = self.queue_commit(message, wait_for_queue) {
            self.router.cancel(request_id);
            return Err(error);
        }

        Ok(SentCommit {
            response_rx,
            request_id,
            kind,
            deadline,
            has_writes,
            notice,
        })
    }

    fn slow_write_admission(
        &self,
        families: impl IntoIterator<Item = u32>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if !self.write_admission.enabled() {
            return Ok(());
        }
        let queue_soft = self
            .msg_tx
            .capacity()
            .is_some_and(|capacity| self.msg_tx.len() >= capacity.saturating_mul(3) / 4);
        let delay = families
            .into_iter()
            .map(|cf| self.write_admission.delay(cf, queue_soft))
            .max()
            .unwrap_or_default();
        if delay.is_zero() {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let until = OperationDeadline::from_start(started, delay).earlier(*deadline);
        let result = (|| {
            while !until.is_expired() {
                self.ensure_read_authority()?;
                self.ensure_open()?;
                std::thread::sleep(until.remaining().min(Duration::from_millis(1)));
            }
            self.ensure_open()?;
            self.ensure_read_authority()?;
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(
                    "write deadline exhausted before admission".into(),
                ));
            }
            Ok(())
        })();
        let elapsed = started.elapsed();
        self.write_admission.record_delay(elapsed);
        #[cfg(feature = "otel")]
        tracing::event!(
            name: "midge.write.stall.wait",
            tracing::Level::INFO,
            midge.wait_ns = cntryl_midge_core::telemetry::spans::number(elapsed.as_nanos()),
        );
        result
    }

    /// Check if writes should be stalled for the given column family.
    ///
    /// Returns `true` when the runtime reports pressure for this family.
    ///
    /// This probe is an advisory preflight. If the runtime cannot answer promptly,
    /// report stalled instead of letting a client commit block indefinitely.
    ///
    #[cfg(test)]
    pub fn check_write_stall(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> MidgeResult<bool> {
        self.check_write_stall_status(cf_id, false)
            .map(|pressure| pressure != Some(0))
    }

    pub(crate) fn check_ingest_write_stall(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> MidgeResult<()> {
        let pressure = self.check_write_stall_status(cf_id, true)?;
        if pressure == Some(0) {
            return Ok(());
        }
        let mask = pressure.unwrap_or_default();
        self.diagnostics.record_ingest_hint_pressure(mask);
        Err(ingest_stall_error(cf_id, mask))
    }

    /// A missing reply is a conservative stall with no known cause.
    fn check_write_stall_status(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        ingest_admission: bool,
    ) -> MidgeResult<Option<u8>> {
        let response = self.send_and_wait_timeout(
            RuntimeMsg::CheckWriteStall {
                request_id: next_request_id()?,
                cf_id,
            },
            WRITE_STALL_STATUS_TIMEOUT,
        );
        let response = match response {
            Err(error @ MidgeError::WriteStall(_)) if ingest_admission => {
                // A full queue can reject the admission check itself. Generic
                // control requests remain excluded by map_submission_error.
                self.diagnostics.record_write_admission_rejection(
                    crate::diagnostics::WriteAdmissionRejection::Queue,
                );
                return Err(error);
            }
            other => other?,
        };

        match response {
            Some(RuntimeResponse::WriteStallStatus { pressure_mask, .. }) => {
                Ok(Some(pressure_mask))
            }
            Some(RuntimeResponse::Error { error, .. }) => Err(error),
            Some(_) => Err(MidgeError::Internal(
                "Unexpected response to CheckWriteStall".to_string(),
            )),
            None => Ok(None),
        }
    }
}

pub(crate) fn ingest_stall_error(
    cf_id: cntryl_midge_core::types::ColumnFamilyId,
    mask: u8,
) -> MidgeError {
    use crate::runtime::write_admission::{
        PRESSURE_CLOUD_CAPACITY, PRESSURE_CLOUD_WAL, PRESSURE_COMPACTION_DEBT, PRESSURE_L0,
        PRESSURE_MEMORY,
    };
    let causes = [
        (
            PRESSURE_MEMORY,
            WriteStallReason::MemtableMemory,
            "memtable memory pressure",
        ),
        (PRESSURE_L0, WriteStallReason::L0Slots, "no free L0 slot"),
        (
            PRESSURE_COMPACTION_DEBT,
            WriteStallReason::CompactionDebt,
            "pending compaction debt",
        ),
        (
            PRESSURE_CLOUD_WAL,
            WriteStallReason::CloudWal,
            "a cloud WAL upload that must catch up",
        ),
        (
            PRESSURE_CLOUD_CAPACITY,
            WriteStallReason::LocalDisk,
            "cloud storage capacity",
        ),
    ];
    let active: Vec<_> = causes
        .into_iter()
        .filter(|(bit, ..)| mask & bit != 0)
        .collect();
    let mut message = format!("write stalled for CF {cf_id}");
    if !active.is_empty() {
        let names: Vec<_> = active.iter().map(|(.., cause)| *cause).collect();
        message.push_str(" due to ");
        message.push_str(&names.join(", "));
    }
    // The message names every cause; the reason is the first of them.
    let reason = active
        .first()
        .map_or(WriteStallReason::Deferred, |(_, reason, _)| *reason);
    WriteStall::new(reason, message).with_family(cf_id).into()
}
