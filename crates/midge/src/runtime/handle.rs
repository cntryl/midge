//! Runtime request handle and synchronous request APIs.

use super::lifecycle::{ShutdownState, ShutdownTerminal};
use super::{
    next_request_id, snapshot_cache, snapshot_pins, ResponseRouter, RuntimeLifecycle,
    RuntimeLifecycleState, RuntimeMsg, RuntimeResponse, RuntimeTransactionGuard,
    SpilledTransactionSubmission, TransactionSubmission,
};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use crossbeam::channel::Sender;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

const WRITE_STALL_STATUS_TIMEOUT: Duration = Duration::from_millis(250);

/// Remote SST retention ends when this cloud holder loses its lease. Local
/// snapshot pins cannot retain files against a successor in another process.
#[derive(Clone)]
pub(super) struct CloudReadAuthority {
    selected: Option<cntryl_midge_durability::selection::remote::CloudReadLease>,
    healthy: Option<Arc<std::sync::atomic::AtomicBool>>,
    validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    epoch: u64,
}

impl CloudReadAuthority {
    pub(super) fn from_runtime(
        state: &super::RuntimeState,
        config: &super::RuntimeConfig,
    ) -> MidgeResult<Option<Self>> {
        let selected = state
            .wal
            .cloud_owner()
            .map(|owner| owner.read_lease(&state.fs, config.writer_epoch))
            .transpose()?;
        if selected.is_none() && config.hybrid_storage.is_none() {
            return Ok(None);
        }
        Ok(Some(Self {
            selected,
            healthy: config.lease_healthy.clone(),
            validity: config.lease_validity.clone(),
            epoch: config.writer_epoch,
        }))
    }

    fn check(&self) -> MidgeResult<()> {
        if let Some(lease) = &self.selected {
            lease.check()?;
        }
        if self
            .healthy
            .as_ref()
            .is_some_and(|healthy| !healthy.load(Ordering::Acquire))
        {
            return Err(MidgeError::Fenced("cloud read lease is unhealthy".into()));
        }
        if let Some(validity) = &self.validity {
            validity
                .remaining(self.epoch)
                .map_err(|error| error.into_validation_error("cloud read lease validity lost"))?;
        }
        Ok(())
    }
}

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
    pub(crate) storage_budget: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    pub(crate) sst_read_fs: Option<Arc<dyn cntryl_midge_core::io::Fs>>,
    pub(super) read_authority: Option<CloudReadAuthority>,
    pub(crate) lifecycle: Arc<RuntimeLifecycle>,
    pub(super) runtime_response_timeout: Duration,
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
                MidgeError::WriteStall("runtime request queue is full".to_string())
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
            .map_or(Ok(()), CloudReadAuthority::check)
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
    ) -> RuntimeSnapshotAcquisition<'_> {
        RuntimeSnapshotAcquisition {
            guard: Some(self.snapshot_pins.begin_acquisition(sequence_floor)),
            handle: self,
        }
    }

    pub(crate) fn register_snapshot_pin_while_acquiring(
        &self,
        snapshot_id: u64,
        sequence: u64,
        pinned_sst_names: std::sync::Arc<std::collections::HashSet<String>>,
    ) -> bool {
        self.snapshot_pins
            .register_while_acquired(snapshot_id, sequence, pinned_sst_names)
    }

    /// Queue at most one snapshot-release GC retry. A burst of releases while
    /// the event loop is busy would otherwise fill the bounded queue and make
    /// unrelated requests (DDL, writes) fail with `WriteStall`.
    fn queue_gc_retry(&self) {
        if !self.snapshot_pins.claim_gc_retry_slot() {
            return;
        }
        if self.msg_tx.try_send(RuntimeMsg::RetryGc).is_err() {
            self.snapshot_pins.begin_queued_gc_retry();
        }
    }

    pub(crate) fn unregister_snapshot_pin(&self, snapshot_id: u64) -> bool {
        let (removed, released_last_sst_pin) =
            self.snapshot_pins.unregister_with_gc_hint(snapshot_id);
        if released_last_sst_pin {
            // Snapshot release must never block transaction drop, especially
            // after shutdown has entered Closing. Maintenance can retry GC on
            // its normal cadence if this bounded queue is currently full.
            self.queue_gc_retry();
        }
        removed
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

    pub(crate) fn send_apply_transaction_and_wait(
        &self,
        request_id: u64,
        submission: TransactionSubmission,
    ) -> MidgeResult<RuntimeResponse> {
        let started = std::time::Instant::now();
        let deadline = OperationDeadline::from_start(started, self.runtime_response_timeout);
        self.slow_write_admission(
            submission
                .ops
                .iter()
                .map(super::transaction_spill::op_cf_id),
            &deadline,
        )?;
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
        self.submit_transaction(message, started, deadline, has_writes)
    }

    pub(crate) fn send_spilled_transaction_and_wait(
        &self,
        request_id: u64,
        submission: SpilledTransactionSubmission,
    ) -> MidgeResult<RuntimeResponse> {
        let started = std::time::Instant::now();
        let deadline = OperationDeadline::from_start(started, self.runtime_response_timeout);
        if self.write_admission.enabled() {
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
        self.submit_transaction(message, started, deadline, has_writes)
    }

    /// A refused submission has no effects. Once the queue accepts it, the
    /// runtime owns completion even if the caller's response deadline expires.
    fn submit_transaction(
        &self,
        message: RuntimeMsg,
        started: std::time::Instant,
        deadline: OperationDeadline,
        has_writes: bool,
    ) -> MidgeResult<RuntimeResponse> {
        let request_id = message.request_id().ok_or_else(|| {
            MidgeError::Internal("transaction submission missing request ID".into())
        })?;
        let kind = message.kind_name();
        let submission_guard = self.lifecycle.begin_submission()?;
        let response_rx = self
            .router
            .register_with_deadline(request_id, kind, started, deadline);
        if let Err(error) = self.msg_tx.try_send(message) {
            self.router.cancel(request_id);
            return Err(self.map_submission_error(error));
        }
        drop(submission_guard);

        self.receive_routed_response(
            &response_rx,
            kind,
            request_id,
            deadline.remaining(),
            has_writes,
        )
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

    fn receive_routed_response(
        &self,
        response_rx: &crossbeam::channel::Receiver<RuntimeResponse>,
        request_kind: &'static str,
        request_id: u64,
        timeout: Duration,
        has_writes: bool,
    ) -> MidgeResult<RuntimeResponse> {
        match response_rx.recv_timeout(timeout) {
            Ok(response) => Ok(response),
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                if self.router.abandon(request_id, timeout) {
                    Err(cntryl_midge_core::common::error::classify_commit_error(
                        Self::response_timeout_error(request_kind, request_id, timeout),
                        !has_writes,
                    ))
                } else {
                    response_rx.recv().map_err(|_| {
                        MidgeError::Internal(
                            "Response channel closed while transaction completion owned the request"
                                .to_string(),
                        )
                    })
                }
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                Err(MidgeError::Internal("Response channel closed".to_string()))
            }
        }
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

fn ingest_stall_error(cf_id: cntryl_midge_core::types::ColumnFamilyId, mask: u8) -> MidgeError {
    use crate::runtime::write_admission::{
        PRESSURE_CLOUD_CAPACITY, PRESSURE_CLOUD_PENDING, PRESSURE_COMPACTION_DEBT, PRESSURE_L0,
        PRESSURE_MEMORY, PRESSURE_UPLOAD_STALLED,
    };
    let causes = [
        (PRESSURE_MEMORY, "memtable memory pressure"),
        (PRESSURE_L0, "no free L0 slot"),
        (PRESSURE_COMPACTION_DEBT, "pending compaction debt"),
        (PRESSURE_CLOUD_PENDING, "cloud WAL backlog"),
        (PRESSURE_CLOUD_CAPACITY, "cloud storage capacity"),
        (PRESSURE_UPLOAD_STALLED, "cloud WAL upload pressure"),
    ];
    let reasons: Vec<_> = causes
        .into_iter()
        .filter_map(|(bit, cause)| (mask & bit != 0).then_some(cause))
        .collect();
    let mut message = format!("write stalled for CF {cf_id}");
    if !reasons.is_empty() {
        message.push_str(" due to ");
        message.push_str(&reasons.join(", "));
    }
    MidgeError::WriteStall(message)
}

/// Snapshot acquisition held by an API thread. When it ends it queues a GC
/// retry on the API queue if GC deferred behind it, so the retry runs after
/// the request that caller was waiting on.
pub(crate) struct RuntimeSnapshotAcquisition<'a> {
    guard: Option<snapshot_pins::SnapshotAcquisitionGuard<'a>>,
    handle: &'a RuntimeHandle,
}

impl Drop for RuntimeSnapshotAcquisition<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if self.handle.snapshot_pins.take_gc_deferred() {
            self.handle.queue_gc_retry();
        }
    }
}
