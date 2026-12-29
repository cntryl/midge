//! A live incumbent and a replacement exchange one epoch-bound record.
//! All repair and writable recovery still run through fenced engine startup.

pub(super) mod cloud;
mod incumbent;
pub(super) mod recovery;

use super::{Engine, OpenOptions};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::lease::{handoff::writer_generation, LeaderStore, LeaseClock};
pub(super) use incumbent::{Control, Incumbent};
use serde::{Deserialize, Serialize};
use std::sync::{mpsc::SyncSender, Arc};
use std::time::Duration;

const ACTIVE_POLL: Duration = Duration::from_millis(40);
const IDLE_POLL: Duration = Duration::from_secs(10);
const PREPARATION_POLL: Duration = Duration::from_secs(1);
const CUTOVER_POLL: Duration = Duration::from_millis(20);

fn next_cutover_poll(started: std::time::Instant, previous: Duration) -> Duration {
    let limit = if started.elapsed() < Duration::from_secs(1) {
        Duration::from_millis(75)
    } else {
        Duration::from_millis(400)
    };
    (previous * 2).min(limit)
}

/// Readiness of a writer participating in a planned replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterState {
    Serving,
    Draining,
    Retired,
}

/// Admission transition reported to a nonblocking state observer.
#[derive(Debug, Clone, Copy)]
pub struct WriterStateChange {
    pub state: WriterState,
    pub at: std::time::SystemTime,
}

/// Policy for one deployment generation.
#[derive(Debug, Clone)]
pub struct WriterHandoffConfig {
    generation: u64,
    grace: Duration,
    observer: Option<SyncSender<WriterStateChange>>,
}

impl WriterHandoffConfig {
    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            grace: Duration::from_millis(250),
            observer: None,
        }
    }

    #[must_use]
    pub fn transaction_drain_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// State notifications are best effort when the receiver is full.
    /// Call `Engine::writer_state` to read the current authoritative state.
    #[must_use]
    pub fn state_observer(mut self, observer: SyncSender<WriterStateChange>) -> Self {
        self.observer = Some(observer);
        self
    }

    pub(crate) fn new_identity(&self) -> String {
        format!(
            "midge-handoff-v1/{}/{}",
            self.generation,
            uuid::Uuid::new_v4()
        )
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum Phase {
    Serving,
    Prepare,
    Prepared,
    Request,
    Confirm,
    Ready,
    Deferred,
    Cancelled,
    Failed,
    Incompatible,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    #[serde(skip)]
    revision: Option<Revision>,
    version: u8,
    topology: String,
    incumbent: String,
    epoch: u64,
    candidate: String,
    phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    expires_ms: i64,
    point: Option<recovery::RecoveryPoint>,
}

impl Record {
    /// Expiry is judged by the lease clock, like the lease it protects, so a
    /// test can step a process past an abandoned attempt without waiting.
    fn expired(&self, clock: &LeaseClock) -> bool {
        self.expires_ms <= clock.now_millis()
    }
    fn expires_in(&mut self, duration: Duration, clock: &LeaseClock) {
        self.expires_ms = clock
            .now_millis()
            .saturating_add(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX));
    }
    fn is_cancellable(&self) -> bool {
        matches!(
            self.phase,
            Phase::Prepare | Phase::Prepared | Phase::Request | Phase::Confirm
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Revision {
    Local(cntryl_midge_durability::lease::handoff::Revision),
    Cloud(cntryl_midge_storage::cloud::ObjectMetadata),
}

#[derive(Clone)]
enum Mailbox {
    Local(Arc<dyn LeaderStore>),
    Cloud(Arc<cloud::Participant>),
}

impl Mailbox {
    fn connect_candidate(
        opts: &mut OpenOptions,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Self> {
        if cloud::configured(opts) {
            return cloud::Participant::connect(opts, deadline).map(Self::Cloud);
        }
        let lease = super::startup::replacement_lease(opts, remaining(deadline)?)?;
        lease
            .get_leader_store()
            .map(Self::Local)
            .ok_or_else(|| MidgeError::NotSupported("storage lacks writer handoff".into()))
    }

    fn incumbent(&self, deadline: &OperationDeadline) -> MidgeResult<(String, u64)> {
        match self {
            Self::Cloud(cloud) => cloud.incumbent(self, deadline),
            Self::Local(lease) => lease
                .read_current_with_timeout(remaining(deadline)?)?
                .map(|owner| (owner.holder_id, owner.epoch))
                .ok_or_else(|| MidgeError::LeaseUnavailable("no incumbent writer".into())),
        }
    }

    fn backend(&self) -> MidgeResult<&dyn cntryl_midge_durability::lease::handoff::HandoffStore> {
        let Self::Local(lease) = self else {
            return Err(MidgeError::Internal("local mailbox required".into()));
        };
        lease
            .handoff()
            .ok_or_else(|| MidgeError::NotSupported("lease lacks writer handoff".into()))
    }

    fn read(&self, timeout: Duration) -> MidgeResult<Option<Record>> {
        let current = match self {
            Self::Cloud(cloud) => cloud.read(timeout)?,
            Self::Local(_) => self
                .backend()?
                .read(timeout)?
                .map(|entry| (entry.body, Revision::Local(entry.revision))),
        };
        current
            .map(|(body, revision)| {
                if body.len() > 4096 {
                    return Err(MidgeError::Corruption(
                        "writer handoff record exceeds 4 KiB".into(),
                    ));
                }
                let mut record: Record = serde_json::from_slice(&body)
                    .map_err(|e| MidgeError::Corruption(format!("invalid handoff record: {e}")))?;
                if record.version != 1 {
                    return Err(MidgeError::NotSupported(
                        "unknown writer handoff version".into(),
                    ));
                }
                record.revision = Some(revision);
                Ok(record)
            })
            .transpose()
    }

    fn replace(&self, old: Option<&Record>, next: &Record, timeout: Duration) -> MidgeResult<bool> {
        let encode =
            |record: &Record| serde_json::to_vec(record).expect("handoff fields serialize");
        let deadline = OperationDeadline::from_budget(timeout);
        let wire = encode(next);
        let revision = old.and_then(|record| record.revision.as_ref());
        if let Self::Cloud(cloud) = self {
            return cloud.replace(revision, &wire, &deadline);
        }
        let expected = match revision {
            Some(Revision::Local(value)) => Some(value),
            None => None,
            Some(Revision::Cloud(_)) => {
                return Err(MidgeError::Fenced("foreign handoff revision".into()))
            }
        };
        let backend = self.backend()?;
        match backend.replace(expected, &wire, timeout) {
            Err(error @ cntryl_midge_durability::lease::LeaseError::Indeterminate(_)) => {
                // An applied mailbox transition may lose its response. The writer
                // identity and phase make readback specific to this attempt.
                if backend
                    .read(deadline.remaining())
                    .is_ok_and(|value| value.is_some_and(|v| v.body == wire))
                {
                    Ok(true)
                } else {
                    Err(error.into())
                }
            }
            result => Ok(result?),
        }
    }

    fn transition(&self, current: &Record, phase: Phase, timeout: Duration) -> MidgeResult<bool> {
        self.replace(
            Some(current),
            &Record {
                phase,
                ..current.clone()
            },
            timeout,
        )
    }
}

/// The immutable base selected during preparation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparationStatus {
    pub incumbent_epoch: u64,
    pub prepared_sequence: u64,
}

/// Private preparation for one candidate and one incumbent epoch.
pub struct PreparedReplacement {
    opts: OpenOptions,
    mailbox: Mailbox,
    record: Record,
    status: PreparationStatus,
}

impl Engine {
    /// Stage a replacement while the current engine serves requests.
    ///
    /// # Errors
    /// Returns `NotSupported` for a legacy incumbent and `LeaseHeld` for
    /// a stale generation or a competing replacement.
    pub fn prepare_replacement(
        mut opts: OpenOptions,
        timeout: Duration,
    ) -> MidgeResult<PreparedReplacement> {
        let deadline = OperationDeadline::from_budget(timeout);
        let config = opts.handoff.clone().ok_or_else(|| {
            MidgeError::InvalidArgument("writer_handoff configuration is required".into())
        })?;
        let mailbox = Mailbox::connect_candidate(&mut opts, &deadline)?;
        let (incumbent, epoch) = mailbox.incumbent(&deadline)?;
        let generation = writer_generation(&incumbent).ok_or_else(|| {
            MidgeError::NotSupported("incumbent does not advertise writer handoff".into())
        })?;
        if config.generation <= generation {
            return Err(MidgeError::LeaseHeld(
                "replacement requires a newer deployment generation".into(),
            ));
        }
        epoch
            .checked_add(1)
            .ok_or(MidgeError::LeaseEpochExhausted)?;
        if let Mailbox::Cloud(cloud) = &mailbox {
            cloud.require_fresh_candidate()?;
        }
        let old = mailbox.read(remaining(&deadline)?)?;
        if old.as_ref().is_some_and(|r| {
            r.epoch == epoch
                && !r.expired(&opts.lease_clock())
                && !matches!(
                    r.phase,
                    Phase::Deferred | Phase::Cancelled | Phase::Failed | Phase::Incompatible
                )
        }) {
            return Err(MidgeError::LeaseHeld(
                "another replacement is preparing".into(),
            ));
        }
        let mut record = Record {
            revision: None,
            version: 1,
            topology: recovery::topology(&opts),
            incumbent,
            epoch,
            candidate: config.new_identity(),
            phase: Phase::Prepare,
            reason: None,
            expires_ms: 0,
            point: None,
        };
        record.expires_in(remaining(&deadline)?, &opts.lease_clock());
        if !mailbox.replace(old.as_ref(), &record, remaining(&deadline)?)? {
            return Err(MidgeError::LeaseHeld(
                "another replacement won preparation".into(),
            ));
        }
        let status = PreparationStatus {
            incumbent_epoch: record.epoch,
            prepared_sequence: 0,
        };
        let mut prepared = PreparedReplacement {
            opts,
            mailbox,
            record,
            status,
        };
        let mut poll = ACTIVE_POLL;
        loop {
            let current = prepared.read_attempt(&deadline)?;
            if current.phase == Phase::Prepared {
                let base = current
                    .point
                    .as_ref()
                    .ok_or_else(|| MidgeError::Corruption("missing preparation base".into()))?;
                recovery::stage(&prepared.opts, &prepared.mailbox, &deadline)?;
                prepared.status.prepared_sequence = base.sequence;
                prepared.record = current;
                return Ok(prepared);
            }
            if current.phase == Phase::Incompatible {
                return Err(MidgeError::CompatibilityError(
                    "replacement storage topology differs from the incumbent".into(),
                ));
            }
            if current.phase == Phase::Deferred {
                return Err(MidgeError::Busy(
                    current
                        .reason
                        .unwrap_or_else(|| "preparation deferred".into()),
                ));
            }
            std::thread::sleep(poll.min(remaining(&deadline)?));
            poll = (poll * 2).min(PREPARATION_POLL);
        }
    }

    #[must_use]
    pub fn writer_state(&self) -> WriterState {
        if self.runtime_handle.is_open() {
            self.handoff
                .as_ref()
                .map_or(WriterState::Serving, Incumbent::state)
        } else {
            WriterState::Retired
        }
    }
    #[cfg(feature = "internal-testing")]
    pub(crate) fn handoff_cold_recovery_fallback(&self) -> bool {
        self.handoff
            .as_ref()
            .is_some_and(|owner| owner.cold_fallback)
    }
}

impl PreparedReplacement {
    #[must_use]
    pub fn status(&self) -> PreparationStatus {
        self.status
    }

    fn read_attempt(&self, deadline: &OperationDeadline) -> MidgeResult<Record> {
        self.mailbox
            .read(remaining(deadline)?)?
            .filter(|r| {
                r.epoch == self.record.epoch
                    && r.candidate == self.record.candidate
                    && r.incumbent == self.record.incumbent
            })
            .ok_or_else(|| MidgeError::LeaseHeld("replacement attempt has been superseded".into()))
    }

    /// Request cutover and return the strictly recovered successor.
    ///
    /// # Errors
    /// Returns `Busy` when the incumbent defers, or `LeaseIndeterminate`
    /// when ownership could have changed without confirmation.
    pub fn promote(mut self, timeout: Duration) -> MidgeResult<Engine> {
        let deadline = OperationDeadline::from_budget(timeout);
        let mut request = self.record.clone();
        if let Mailbox::Cloud(cloud) = &self.mailbox {
            cloud.require_fresh_candidate()?;
            cloud.verify_base(&self.record, &deadline)?;
        }
        request.phase = Phase::Request;
        request.expires_in(remaining(&deadline)?, &self.opts.lease_clock());
        if !self
            .mailbox
            .replace(Some(&self.record), &request, remaining(&deadline)?)?
        {
            return Err(MidgeError::LeaseHeld("prepared replacement changed".into()));
        }
        self.record = request;
        let point = self.await_assignment(&deadline).or_else(|error| {
            if self.record.phase == Phase::Ready {
                // Consent is irrevocable. A new generation may have replaced
                // the mailbox between our lease read and our mailbox read.
                if let Ok(Some(point)) = self.assigned_point(&deadline) {
                    return Ok(point);
                }
                return Err(MidgeError::LeaseIndeterminate(format!(
                    "cannot confirm the named writer after consent: {error}"
                )));
            }
            Err(self.reconcile_error(error))
        })?;
        // The final record was confirmed while the predecessor was parked.
        let mut opts = self.opts.clone().for_assigned_writer(
            self.record.candidate.clone(),
            self.record
                .epoch
                .checked_add(1)
                .ok_or_else(|| MidgeError::LeaseIndeterminate("writer epoch exhausted".into()))?,
            remaining(&deadline)?,
        );
        opts.handoff_point = Some(point);
        Engine::open(opts)
    }

    fn assigned_point(
        &self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<recovery::RecoveryPoint>> {
        let assigned = match &self.mailbox {
            Mailbox::Cloud(cloud) => cloud.assigned(&self.record, deadline)?,
            Mailbox::Local(lease) => lease
                .read_current_with_timeout(remaining(deadline)?)?
                .is_some_and(|owner| {
                    owner.holder_id == self.record.candidate
                        && self.record.epoch.checked_add(1) == Some(owner.epoch)
                }),
        };
        if !assigned {
            return Ok(None);
        }
        self.record
            .point
            .clone()
            .map(Some)
            .ok_or_else(|| MidgeError::Corruption("assigned handoff lacks final proof".into()))
    }

    fn await_assignment(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<recovery::RecoveryPoint> {
        let mut started = std::time::Instant::now();
        let mut poll = CUTOVER_POLL;
        loop {
            if self.record.phase == Phase::Ready {
                if let Some(point) = self.assigned_point(deadline)? {
                    return Ok(point);
                }
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::handoff::ready_owner_not_observed"
                );
            }
            let current = self.read_attempt(deadline)?;
            if current.phase != self.record.phase {
                started = std::time::Instant::now();
                poll = CUTOVER_POLL;
            }
            self.record = current;
            match self.record.phase {
                Phase::Confirm => {
                    let point = self.record.point.as_ref().ok_or_else(|| {
                        MidgeError::Corruption("missing final handoff point".into())
                    })?;
                    recovery::verify(&self.opts, &self.mailbox, point, deadline)?;
                    if self
                        .mailbox
                        .transition(&self.record, Phase::Ready, remaining(deadline)?)?
                    {
                        // Ready is the candidate's irrevocable consent to this exact
                        // frozen recovery point. Only the lease establishes ownership.
                        self.record.phase = Phase::Ready;
                    }
                }
                Phase::Deferred | Phase::Cancelled => {
                    return Err(MidgeError::Busy(
                        self.record
                            .reason
                            .clone()
                            .unwrap_or_else(|| "incumbent deferred handoff".into()),
                    ))
                }
                Phase::Failed => {
                    return Err(MidgeError::LeaseIndeterminate(
                        "incumbent could not finish assignment".into(),
                    ))
                }
                _ => {}
            }
            std::thread::sleep(poll.min(remaining(deadline)?));
            poll = next_cutover_poll(started, poll);
        }
    }

    fn reconcile_error(&self, error: MidgeError) -> MidgeError {
        if matches!(error, MidgeError::Busy(_) | MidgeError::LeaseHeld(_)) {
            return error;
        }
        if self
            .cancel_once(&self.best_effort_cancel_deadline())
            .unwrap_or(false)
        {
            error
        } else {
            MidgeError::LeaseIndeterminate(format!(
                "writer handoff outcome unresolved after {:?} at epoch {}: {error}",
                self.record.phase, self.record.epoch
            ))
        }
    }

    fn best_effort_cancel_deadline(&self) -> OperationDeadline {
        OperationDeadline::from_budget(
            self.opts
                .storage_io_timeout()
                .min(Duration::from_millis(100)),
        )
    }

    /// Cancel the attempt and wait until the mailbox shows it is terminal.
    ///
    /// Returning `Ok` means this attempt can no longer be promoted and no
    /// longer prevents a later candidate from preparing. Writer ownership
    /// remains with the current lease holder.
    ///
    /// # Errors
    /// Returns `LeaseIndeterminate` when the mailbox does not show a terminal
    /// state within `timeout`, or when consent was already given and the
    /// attempt can no longer be cancelled. An unresolved attempt may still
    /// block competing candidates, and `cancel` may be called again.
    pub fn cancel(&mut self, timeout: Duration) -> MidgeResult<()> {
        let deadline = OperationDeadline::from_budget(timeout);
        loop {
            match self.cancel_once(&deadline) {
                Ok(true) => {
                    remaining(&deadline).map_err(|error| self.unresolved_cancel(&error))?;
                    self.record.phase = Phase::Cancelled;
                    return Ok(());
                }
                // The conditional transition lost a race; re-read and decide again.
                Ok(false) => {}
                Err(error) => return Err(self.unresolved_cancel(&error)),
            }
        }
    }

    fn unresolved_cancel(&self, cause: &dyn std::fmt::Display) -> MidgeError {
        MidgeError::LeaseIndeterminate(format!(
            "writer handoff cancellation unresolved at epoch {}: {cause}",
            self.record.epoch
        ))
    }

    fn cancel_once(&self, deadline: &OperationDeadline) -> MidgeResult<bool> {
        let Some(current) = self.mailbox.read(remaining(deadline)?)? else {
            return Ok(true);
        };
        if current.candidate != self.record.candidate || current.phase == Phase::Deferred {
            return Ok(true);
        }
        if matches!(
            current.phase,
            Phase::Cancelled | Phase::Failed | Phase::Incompatible
        ) {
            return Ok(true);
        }
        if !current.is_cancellable() {
            return Err(MidgeError::Busy("attempt is not cancellable".into()));
        }
        cntryl_midge_core::failpoints::fail_point!(
            "midge::handoff::cancel_transition_unavailable",
            |_| Err(MidgeError::Timeout("injected cancellation failure".into()))
        );
        self.mailbox
            .transition(&current, Phase::Cancelled, remaining(deadline)?)
    }
}

impl Drop for PreparedReplacement {
    fn drop(&mut self) {
        if self.record.is_cancellable() {
            let _ = self.cancel_once(&self.best_effort_cancel_deadline());
        }
    }
}

fn remaining(deadline: &OperationDeadline) -> MidgeResult<Duration> {
    deadline
        .clamp_nonzero(Duration::MAX)
        .ok_or_else(|| MidgeError::Timeout("writer handoff deadline expired".into()))
}
