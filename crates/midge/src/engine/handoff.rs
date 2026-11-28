//! A live incumbent and a replacement exchange one epoch-bound record.
//! All repair and writable recovery still run through fenced engine startup.

mod incumbent;
pub(super) mod recovery;

use super::{Engine, OpenOptions};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::lease::{handoff::writer_generation, LeaderStore};
pub(super) use incumbent::Incumbent;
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
pub(super) const PRIVATE_CACHE_LOCK: &str = ".midge_private_cache.v1.lock";

#[derive(Clone)]
pub(crate) struct PrivateCache(Arc<dyn cntryl_midge_core::io::traits::FsLock>);

impl std::fmt::Debug for PrivateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateCache")
    }
}

impl PrivateCache {
    pub(super) fn reserve(opts: &mut OpenOptions) -> MidgeResult<()> {
        use cntryl_midge_core::io::{FsError, FsPath};
        if opts.handoff.is_none()
            || !matches!(
                opts.storage(),
                crate::Storage::Cloud { .. } | crate::Storage::CloudSimulated { .. }
            )
        {
            return Ok(());
        }
        if let Some(guard) = &opts.handoff_cache {
            return guard.0.validate_held().map_err(FsError::into_midge);
        }
        let root = super::startup::handoff_root(opts)?;
        cntryl_midge_core::failpoints::fail_point!("midge::handoff::before_private_cache_lock");
        let lock = root
            .try_lock_exclusive(&FsPath::new(PRIVATE_CACHE_LOCK))
            .map_err(|error| match error {
                FsError::AlreadyExists(_) => MidgeError::LeaseHeld(
                    "cloud writer handoff needs a private cache directory for each process".into(),
                ),
                other => other.into_midge(),
            })?;
        opts.handoff_cache = Some(Self(Arc::from(lock)));
        Ok(())
    }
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
    revision: Option<cntryl_midge_durability::lease::handoff::Revision>,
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
    fn expired(&self) -> bool {
        self.expires_ms <= chrono::Utc::now().timestamp_millis()
    }
    fn expires_in(&mut self, duration: Duration) {
        self.expires_ms = chrono::Utc::now()
            .timestamp_millis()
            .saturating_add(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX));
    }
    fn is_cancellable(&self) -> bool {
        matches!(
            self.phase,
            Phase::Prepare | Phase::Prepared | Phase::Request | Phase::Confirm
        )
    }
}

#[derive(Clone)]
struct Mailbox(Arc<dyn LeaderStore>);

impl Mailbox {
    fn connect_candidate(
        opts: &mut OpenOptions,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Self> {
        // Reuse the candidate's transports through admission. Its lease receives a
        // fresh owner token and monotonic validity deadline.
        if matches!(opts.storage(), crate::Storage::Cloud { .. }) {
            recovery::CloudStores::warm(opts, deadline)?;
        }
        let lease = super::startup::replacement_lease(opts, remaining(deadline)?)?;
        lease
            .get_leader_store()
            .map(Self)
            .ok_or_else(|| MidgeError::NotSupported("storage lacks writer handoff".into()))
    }

    fn backend(&self) -> MidgeResult<&dyn cntryl_midge_durability::lease::handoff::HandoffStore> {
        self.0
            .handoff()
            .ok_or_else(|| MidgeError::NotSupported("lease lacks writer handoff".into()))
    }

    fn read(&self, timeout: Duration) -> MidgeResult<Option<Record>> {
        self.backend()?
            .read(timeout)?
            .map(|entry| {
                if entry.body.len() > 4096 {
                    return Err(MidgeError::Corruption(
                        "writer handoff record exceeds 4 KiB".into(),
                    ));
                }
                let mut record: Record = serde_json::from_slice(&entry.body)
                    .map_err(|e| MidgeError::Corruption(format!("invalid handoff record: {e}")))?;
                if record.version != 1 {
                    return Err(MidgeError::NotSupported(
                        "unknown writer handoff version".into(),
                    ));
                }
                record.revision = Some(entry.revision);
                Ok(record)
            })
            .transpose()
    }

    fn replace(&self, old: Option<&Record>, next: &Record, timeout: Duration) -> MidgeResult<bool> {
        let encode =
            |record: &Record| serde_json::to_vec(record).expect("handoff fields serialize");
        let deadline = OperationDeadline::from_budget(timeout);
        let wire = encode(next);
        let backend = self.backend()?;
        match backend.replace(
            old.and_then(|record| record.revision.as_ref()),
            &wire,
            timeout,
        ) {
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
        let owner = mailbox
            .0
            .read_current_with_timeout(remaining(&deadline)?)?
            .ok_or_else(|| MidgeError::LeaseUnavailable("no incumbent writer".into()))?;
        let generation = writer_generation(&owner.holder_id).ok_or_else(|| {
            MidgeError::NotSupported("incumbent does not advertise writer handoff".into())
        })?;
        if config.generation <= generation {
            return Err(MidgeError::LeaseHeld(
                "replacement requires a newer deployment generation".into(),
            ));
        }
        owner
            .epoch
            .checked_add(1)
            .ok_or(MidgeError::LeaseEpochExhausted)?;
        PrivateCache::reserve(&mut opts)?;
        let old = mailbox.read(remaining(&deadline)?)?;
        if old.as_ref().is_some_and(|r| {
            r.epoch == owner.epoch
                && !r.expired()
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
            incumbent: owner.holder_id,
            epoch: owner.epoch,
            candidate: config.new_identity(),
            phase: Phase::Prepare,
            reason: None,
            expires_ms: 0,
            point: None,
        };
        record.expires_in(remaining(&deadline)?);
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
                recovery::CloudStores::warm(&mut prepared.opts, &deadline)?;
                prepared.opts.prepared =
                    recovery::stage(&prepared.opts, &prepared.mailbox, base, &deadline)?
                        .map(Arc::new);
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
        request.phase = Phase::Request;
        request.expires_in(remaining(&deadline)?);
        if !self
            .mailbox
            .replace(Some(&self.record), &request, remaining(&deadline)?)?
        {
            return Err(MidgeError::LeaseHeld("prepared replacement changed".into()));
        }
        self.record = request;
        let result = self.await_assignment(&deadline);
        let point = match result {
            Ok(point) => point,
            Err(error) => return Err(self.reconcile_error(error)),
        };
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

    fn await_assignment(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<recovery::RecoveryPoint> {
        let mut started = std::time::Instant::now();
        let mut poll = CUTOVER_POLL;
        loop {
            if self.record.phase == Phase::Ready
                && self
                    .mailbox
                    .0
                    .read_current_with_timeout(remaining(deadline)?)?
                    .is_some_and(|owner| {
                        owner.holder_id == self.record.candidate
                            && self.record.epoch.checked_add(1) == Some(owner.epoch)
                    })
            {
                return self.record.point.clone().ok_or_else(|| {
                    MidgeError::Corruption("assigned handoff lacks final proof".into())
                });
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
                    if matches!(self.opts.prepared.as_deref(), Some(crate::runtime::prepared_recovery::PreparedRecovery::Local {identity,..}) if identity != &point.authority.metadata)
                    {
                        self.opts.prepared = None;
                    }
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
        if self.cancel().unwrap_or(false) {
            error
        } else {
            MidgeError::LeaseIndeterminate(format!(
                "writer handoff outcome unresolved after {:?} at epoch {}: {error}",
                self.record.phase, self.record.epoch
            ))
        }
    }

    fn cancel(&self) -> MidgeResult<bool> {
        let budget = self
            .opts
            .storage_io_timeout()
            .min(Duration::from_millis(100));
        let Some(current) = self.mailbox.read(budget)? else {
            return Ok(true);
        };
        if current.candidate != self.record.candidate || current.phase == Phase::Deferred {
            return Ok(true);
        }
        if !current.is_cancellable() {
            return Ok(false);
        }
        self.mailbox.transition(&current, Phase::Cancelled, budget)
    }
}

impl Drop for PreparedReplacement {
    fn drop(&mut self) {
        if self.record.is_cancellable() {
            let _ = self.cancel();
        }
    }
}

fn remaining(deadline: &OperationDeadline) -> MidgeResult<Duration> {
    deadline
        .clamp_nonzero(Duration::MAX)
        .ok_or_else(|| MidgeError::Timeout("writer handoff deadline expired".into()))
}
