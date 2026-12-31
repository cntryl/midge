use super::{
    recovery, remaining, Arc, Duration, Engine, Mailbox, MidgeError, MidgeResult, OpenOptions,
    OperationDeadline, Phase, Record, WriterHandoffConfig, WriterState, WriterStateChange,
    ACTIVE_POLL, IDLE_POLL,
};
use crate::engine::verification::VerificationBarrierGuard;
use crate::runtime::{next_request_id, RuntimeHandle, RuntimeMsg};
use cntryl_midge_durability::lease::{LeaseClock, LeaseHeartbeat};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

pub(in crate::engine) struct Control {
    state: Mutex<Option<WriterState>>,
    stopping: AtomicBool,
    config: WriterHandoffConfig,
}

impl Control {
    pub(in crate::engine) fn for_open(
        config: WriterHandoffConfig,
        opts: &mut OpenOptions,
    ) -> Arc<Self> {
        let control = Arc::new(Self {
            state: Mutex::default(),
            stopping: false.into(),
            config,
        });
        let owner = Arc::clone(&control);
        let user_hook = opts.lease_loss_hook();
        opts.set_lease_loss_hook(Arc::new(move || {
            owner.stopping.store(true, Ordering::Release);
            owner.publish(WriterState::Retired);
            if let Some(hook) = &user_hook {
                hook();
            }
        }));
        control
    }

    fn publish(&self, state: WriterState) {
        self.publish_at(state, std::time::SystemTime::now());
    }

    fn publish_at(&self, state: WriterState, at: std::time::SystemTime) {
        let mut current = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *current == Some(WriterState::Retired) || *current == Some(state) {
            return;
        }
        *current = Some(state);
        if let Some(observer) = &self.config.observer {
            let _ = observer.try_send(WriterStateChange { state, at });
        }
    }
}

pub(in crate::engine) struct Incumbent {
    control: Arc<Control>,
    worker: Option<std::thread::JoinHandle<()>>,
    done: crossbeam::channel::Receiver<()>,
    #[cfg(feature = "internal-testing")]
    pub(in crate::engine) cold_fallback: bool,
}

impl Incumbent {
    pub(in crate::engine) fn start(
        engine: &Engine,
        mut opts: OpenOptions,
        control: Arc<Control>,
        #[cfg(feature = "internal-testing")] cold_fallback: bool,
    ) -> MidgeResult<Self> {
        let (mailbox, holder, epoch, local) =
            if super::cloud::configured(&opts) {
                let deadline = OperationDeadline::from_budget(opts.storage_io_timeout());
                let cloud = super::cloud::Participant::connect(&mut opts, &deadline)?;
                let mailbox = Mailbox::Cloud(cloud.clone());
                engine.runtime_handle.ensure_read_authority()?;
                let (holder, epoch) =
                    cloud.advertise(&mailbox, &opts, control.config.generation, &deadline)?;
                engine.runtime_handle.ensure_read_authority()?;
                (mailbox, holder, epoch, None)
            } else {
                let lease = engine
                    .lease_state
                    .lease
                    .clone()
                    .ok_or_else(|| MidgeError::Fenced("missing local handoff lease".into()))?;
                let heartbeat =
                    engine.lease_state.heartbeat.clone().ok_or_else(|| {
                        MidgeError::Fenced("missing local handoff heartbeat".into())
                    })?;
                let mailbox = Mailbox::Local(lease.get_leader_store().ok_or_else(|| {
                    MidgeError::NotSupported("lease lacks handoff support".into())
                })?);
                (
                    mailbox,
                    lease.holder_id(),
                    lease.epoch(),
                    Some(LocalLease { heartbeat, lease }),
                )
            };
        let worker = Worker {
            mailbox,
            runtime: engine.runtime_handle.clone(),
            ordered_scratch: Arc::clone(
                engine
                    .lease_state
                    .ordered_scratch
                    .as_ref()
                    .expect("open scratch owners"),
            ),
            local,
            holder,
            epoch,
            opts,
            control: Arc::clone(&control),
        };
        engine
            .runtime_handle
            .lifecycle
            .handoff
            .get_or_init(Default::default);
        control.publish(WriterState::Serving);
        let gate = cntryl_midge_core::failpoints::worker_gate();
        let (complete, done) = crossbeam::channel::bounded(1);
        let worker = std::thread::Builder::new()
            .name("midge-writer-handoff".into())
            .spawn(move || {
                gate.run(move || worker.run());
                drop(complete);
            })?;
        Ok(Self {
            control,
            worker: Some(worker),
            done,
            #[cfg(feature = "internal-testing")]
            cold_fallback,
        })
    }

    pub(in crate::engine) fn state(&self) -> WriterState {
        self.control
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .expect("started handoff participant has published readiness")
    }

    pub(in crate::engine) fn request_stop(&self) {
        self.control.stopping.store(true, Ordering::Release);
        if let Some(worker) = &self.worker {
            worker.thread().unpark();
        }
    }

    pub(in crate::engine) fn stop_within(&mut self, timeout: Duration) -> MidgeResult<()> {
        self.request_stop();
        if matches!(
            self.done.recv_timeout(timeout),
            Err(crossbeam::channel::RecvTimeoutError::Timeout)
        ) {
            return Err(MidgeError::Timeout(
                "writer handoff worker is settling".into(),
            ));
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        Ok(())
    }
}
impl Drop for Incumbent {
    fn drop(&mut self) {
        self.request_stop();
    }
}

struct LocalLease {
    heartbeat: Arc<Mutex<LeaseHeartbeat>>,
    lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
}

struct Worker {
    mailbox: Mailbox,
    runtime: RuntimeHandle,
    ordered_scratch: Arc<crate::engine::ordered_scratch::OrderedScratchOwners>,
    local: Option<LocalLease>,
    holder: String,
    epoch: u64,
    opts: OpenOptions,
    control: Arc<Control>,
}

impl Worker {
    fn run(mut self) {
        let io = self.opts.storage_io_timeout();
        let mut poll = Duration::from_millis(100);
        let mut deferred_candidate = None;
        while !self.control.stopping.load(Ordering::Acquire) && self.runtime.is_open() {
            poll = (poll * 2).min(IDLE_POLL);
            match self.mailbox.read(io) {
                Ok(Some(r))
                    if r.incumbent == self.holder
                        && r.epoch == self.epoch
                        && deferred_candidate.as_ref() != Some(&r.candidate)
                        && super::writer_generation(&r.candidate).is_some_and(|generation| {
                            generation > self.control.config.generation
                        })
                        && !r.expired(&self.opts.lease_clock()) =>
                {
                    let result = match r.phase {
                        Phase::Prepare => {
                            poll = ACTIVE_POLL;
                            self.prepare(&r)
                        }
                        Phase::Request => {
                            poll = ACTIVE_POLL;
                            self.drain(&r)
                        }
                        _ => Ok(()),
                    };
                    if let Err(error) = result {
                        // A failed mailbox write can leave the same request visible.
                        // Only a fresh attempt may close admission again.
                        deferred_candidate = Some(r.candidate.clone());
                        tracing::warn!(%error, "writer handoff did not complete");
                        self.defer(&r, &error);
                    }
                }
                Err(error) => tracing::debug!(%error, "cannot poll writer handoff"),
                _ => {}
            }
            std::thread::park_timeout(poll);
        }
    }

    fn defer(&self, attempt: &Record, error: &MidgeError) {
        if self.runtime.is_open()
            && !matches!(error, MidgeError::Fenced(_))
            && !self.control.stopping.load(Ordering::Acquire)
            && self.healthy()
        {
            self.runtime
                .lifecycle
                .draining_handoff
                .store(false, Ordering::SeqCst);
            self.control.publish(WriterState::Serving);
        } else {
            self.runtime
                .lifecycle
                .draining_handoff
                .store(true, Ordering::SeqCst);
            self.control.stopping.store(true, Ordering::Release);
            self.control.publish(WriterState::Retired);
        }
        let io = self.opts.storage_io_timeout();
        cntryl_midge_core::failpoints::fail_point!(
            "midge::handoff::defer_record_unavailable",
            |_| ()
        );
        if let Ok(Some(current)) = self.mailbox.read(io) {
            // Shutdown also closes the runtime. A pre-submission Busy or Closed
            // remains a definite deferral, even when the runtime is not open.
            let deferred = self.runtime.is_open()
                || matches!(error, MidgeError::Busy(_) | MidgeError::Closed(_));
            if current.candidate == attempt.candidate
                && current.epoch == attempt.epoch
                && current.phase != Phase::Cancelled
                && (current.phase != Phase::Ready || deferred)
            {
                let phase = if deferred {
                    Phase::Deferred
                } else {
                    Phase::Failed
                };
                let reason = match error {
                    MidgeError::Busy(detail) | MidgeError::Closed(detail) => {
                        detail.chars().take(180).collect()
                    }
                    MidgeError::Timeout(_) => "checkpoint deadline expired".into(),
                    MidgeError::Fenced(_) => "writer lost authority or healthy storage".into(),
                    _ => format!("writer could not establish the final recovery point: {error}")
                        .chars()
                        .take(180)
                        .collect(),
                };
                let result = Record {
                    phase,
                    reason: Some(reason),
                    ..current.clone()
                };
                let _ = self.mailbox.replace(Some(&current), &result, io);
            }
        }
    }

    fn flush(&self, deadline: &OperationDeadline, final_drain: bool) -> MidgeResult<()> {
        let catalog = self.runtime.snapshot_cache.family_catalog();
        let unlogged = final_drain.then(|| {
            self.runtime
                .lifecycle
                .handoff
                .get()
                .expect("handoff tracking")
                .unlogged_families
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        });
        for &cf_id in catalog
            .keys()
            .filter(|id| unlogged.as_ref().is_none_or(|dirty| dirty.contains(*id)))
        {
            let caller_span = cntryl_midge_core::telemetry::CallerSpan::capture_for_family(cf_id);
            let response = self
                .runtime
                .send_and_wait_timeout(
                    RuntimeMsg::FlushMemtable {
                        request_id: next_request_id()?,
                        cf_id,
                        caller_span,
                    },
                    remaining(deadline)?,
                )?
                .ok_or_else(|| MidgeError::Timeout("handoff family flush timed out".into()))?;
            Engine::finish_flush_response(response)?;
        }
        Ok(())
    }

    fn capture(&self, deadline: &OperationDeadline) -> MidgeResult<recovery::RecoveryPoint> {
        if matches!(self.mailbox, Mailbox::Cloud(_)) {
            return recovery::capture(
                &self.opts,
                &self.mailbox,
                &self.runtime,
                self.runtime.snapshot_cache.applied_sequence(),
                deadline,
            );
        }
        let mut barrier = loop {
            match VerificationBarrierGuard::acquire_for_backup(&self.runtime, remaining(deadline)?)
            {
                Err(MidgeError::Busy(_)) if !self.control.stopping.load(Ordering::Acquire) => {
                    std::thread::park_timeout(ACTIVE_POLL.min(remaining(deadline)?));
                }
                result => break result?,
            }
        };
        checkpoint_health(barrier.health())?;
        let point = recovery::capture(
            &self.opts,
            &self.mailbox,
            &self.runtime,
            barrier.sequence(),
            deadline,
        )?;
        barrier.release()?;
        Ok(point)
    }

    fn prepare(&mut self, record: &Record) -> MidgeResult<()> {
        let deadline = attempt_deadline(record, &self.opts.lease_clock());
        if record.topology != recovery::topology(&self.opts) {
            self.mailbox
                .transition(record, Phase::Incompatible, remaining(&deadline)?)?;
            return Ok(());
        }
        // Ongoing cloud WAL publication already brings logged writes to shared storage.
        // Only unlogged families need an additional cloud checkpoint for preparation.
        let cloud = matches!(
            self.opts.storage(),
            crate::Storage::Cloud { .. } | crate::Storage::CloudSimulated { .. }
        );
        self.flush(&deadline, cloud)?;
        if cloud {
            self.start_cloud_checkpoint(&deadline)?;
        }
        let mut ready = record.clone();
        ready.point = Some(self.capture(&deadline)?);
        ready.phase = Phase::Prepared;
        ready.expires_in(self.opts.lease_ttl(), &self.opts.lease_clock());
        self.mailbox
            .replace(Some(record), &ready, remaining(&deadline)?)?;
        Ok(())
    }

    fn start_cloud_checkpoint(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        let frontier = self.runtime.durability_frontiers.load();
        if frontier.wal_cloud_durable_seq >= frontier.current_sequence {
            return Ok(());
        }
        let seal = RuntimeMsg::SealWalForCloud {
            request_id: next_request_id()?,
            sequence: frontier.current_sequence,
            wait_for_ack: false,
        };
        match self
            .runtime
            .send_and_wait_timeout(seal, remaining(deadline)?)?
        {
            // An existing seal or publication is already carrying this work.
            Some(
                crate::runtime::RuntimeResponse::Ok { .. }
                | crate::runtime::RuntimeResponse::Error {
                    error: MidgeError::Busy(_) | MidgeError::WriteStall(_),
                    ..
                },
            ) => Ok(()),
            Some(crate::runtime::RuntimeResponse::Error { error, .. }) => Err(error),
            None => Err(MidgeError::Timeout(
                "cloud checkpoint preparation timed out".into(),
            )),
            _ => Err(MidgeError::Internal(
                "unexpected handoff checkpoint response".into(),
            )),
        }
    }

    fn healthy(&self) -> bool {
        self.local.as_ref().map_or_else(
            || self.runtime.ensure_read_authority().is_ok(),
            |local| {
                local
                    .heartbeat
                    .try_lock()
                    .is_ok_and(|guard| guard.check_handoff_authority(self.epoch).is_ok())
            },
        )
    }

    fn drain(&self, record: &Record) -> MidgeResult<()> {
        let deadline = OperationDeadline::from_budget(
            attempt_deadline(record, &self.opts.lease_clock())
                .remaining()
                .min(self.opts.runtime_response_timeout()),
        );
        let submitted = Arc::new(crate::runtime::WriterFreezeGate::default());
        let closing = std::time::SystemTime::now();
        self.runtime
            .lifecycle
            .draining_handoff
            .store(true, Ordering::SeqCst);
        self.control.publish_at(WriterState::Draining, closing);
        std::thread::scope(|threads| {
            let (done, completion) = crossbeam::channel::bounded::<()>(0);
            let gate = Arc::clone(&submitted);
            std::thread::Builder::new()
                .name("midge-handoff-deadline".into())
                .spawn_scoped(threads, move || {
                    if matches!(
                        completion.recv_timeout(deadline.remaining()),
                        Err(crossbeam::channel::RecvTimeoutError::Timeout)
                    ) && !gate.close()
                        && self.runtime.is_open()
                        && !self.control.stopping.load(Ordering::Acquire)
                        && self.healthy()
                    {
                        self.runtime
                            .lifecycle
                            .draining_handoff
                            .store(false, Ordering::SeqCst);
                        self.control.publish(WriterState::Serving);
                    }
                })?;
            let result = self.drain_within(record, &deadline, &submitted);
            drop(done);
            result
        })
    }

    fn drain_within(
        &self,
        record: &Record,
        deadline: &OperationDeadline,
        submitted: &Arc<crate::runtime::WriterFreezeGate>,
    ) -> MidgeResult<()> {
        let started = std::time::Instant::now();
        cntryl_midge_core::failpoints::fail_point!("midge::handoff::before_freeze");
        self.wait_for_admitted(deadline)?;
        self.flush(deadline, true)?;
        let admitted = started.elapsed();
        let (resume, parked) = crossbeam::channel::bounded::<crate::runtime::CloudHandoff>(0);
        let sequence = self.freeze(deadline, &parked, submitted)?;
        cntryl_midge_core::failpoints::fail_point!("midge::handoff::after_freeze");
        let checkpoint = started.elapsed();
        let point =
            recovery::capture(&self.opts, &self.mailbox, &self.runtime, sequence, deadline)?;
        let confirm = Record {
            phase: Phase::Confirm,
            point: Some(point),
            ..record.clone()
        };
        if !self
            .mailbox
            .replace(Some(record), &confirm, remaining(deadline)?)?
        {
            return Err(MidgeError::Busy("replacement cancelled the drain".into()));
        }
        let acknowledgement = OperationDeadline::from_budget(
            remaining(deadline)?.min(self.opts.storage_io_timeout()),
        );
        let ready = self.await_ready(record, &acknowledgement)?;
        let confirmed = started.elapsed();
        self.ordered_scratch.drain(Some(remaining(deadline)?))?;
        let budget = remaining(deadline)?;
        if self.control.stopping.load(Ordering::Acquire) {
            return Err(MidgeError::Busy("incumbent is shutting down".into()));
        }
        let Some(local) = &self.local else {
            let result = super::cloud::offer(&resume, &ready, sequence, deadline);
            if submitted.close() {
                self.runtime.lifecycle.begin_shutdown();
                self.control.publish(WriterState::Retired);
                self.control.stopping.store(true, Ordering::Release);
                return result.map_err(|error| {
                    MidgeError::LeaseIndeterminate(format!("cloud offer: {error}"))
                });
            }
            return result.and(Err(MidgeError::Busy(
                "cloud offer did not reach the writer".into(),
            )));
        };
        let result = self.mailbox.backend()?.assign(
            &self.holder,
            self.epoch,
            &ready.candidate,
            budget.min(deadline.remaining()),
            &mut || {
                if deadline.is_expired() {
                    return Err(cntryl_midge_durability::lease::LeaseError::Timeout(
                        "handoff expired before assignment".into(),
                    ));
                }
                local
                    .heartbeat
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .check_handoff_authority(self.epoch)?;
                if submitted.try_submit()? {
                    self.runtime.lifecycle.begin_shutdown();
                    self.control.publish(WriterState::Retired);
                }
                Ok(())
            },
        );
        tracing::debug!(target: "midge::handoff", admitted_ms = admitted.as_millis(), checkpoint_ms = checkpoint.as_millis(), confirmed_ms = confirmed.as_millis(), assigned_ms = started.elapsed().as_millis(), "writer handoff drain");
        drop(resume);
        if submitted.was_submitted() {
            local
                .heartbeat
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .stop();
            local.lease.retire_handoff(self.epoch);
            result.map_err(|error| {
                MidgeError::LeaseIndeterminate(format!("directed lease assignment: {error}"))
            })
        } else {
            result.map_err(|error| {
                MidgeError::Busy(format!(
                    "assignment deferred before ownership submission: {error}"
                ))
            })
        }
    }

    fn wait_for_admitted(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        let grace =
            OperationDeadline::from_budget(self.control.config.grace.min(remaining(deadline)?));
        let tracking = self
            .runtime
            .lifecycle
            .handoff
            .get()
            .expect("handoff tracking");
        loop {
            if grace.is_expired() && tracking.has_application_transactions() {
                return Err(MidgeError::Busy(
                    "admitted transactions exceeded drain grace".into(),
                ));
            }
            let wait = if grace.is_expired() {
                remaining(deadline)?
            } else {
                grace.remaining()
            };
            if self
                .runtime
                .lifecycle
                .wait_for_transactions_within(wait.min(ACTIVE_POLL))
            {
                break;
            }
            if self.control.stopping.load(Ordering::Acquire) {
                return Err(MidgeError::Busy("incumbent is shutting down".into()));
            }
        }
        Ok(())
    }

    fn freeze(
        &self,
        deadline: &OperationDeadline,
        parked: &crossbeam::channel::Receiver<crate::runtime::CloudHandoff>,
        submitted: &Arc<crate::runtime::WriterFreezeGate>,
    ) -> MidgeResult<u64> {
        let unlogged: Arc<[u32]> = self
            .runtime
            .lifecycle
            .handoff
            .get()
            .expect("handoff tracking")
            .unlogged_families
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .copied()
            .collect();
        loop {
            let request_id = next_request_id()?;
            let message = RuntimeMsg::FreezeWriter {
                request_id,
                deadline: *deadline,
                unlogged: Arc::clone(&unlogged),
                resume: parked.clone(),
                submitted: submitted.clone(),
            };
            match self
                .runtime
                .send_and_wait_timeout(message, remaining(deadline)?)?
            {
                Some(crate::runtime::RuntimeResponse::HandoffFlushRequired { .. }) => {
                    self.flush(deadline, true)?;
                }
                Some(crate::runtime::RuntimeResponse::StorageVerificationBarrier {
                    sequence,
                    health,
                    ..
                }) => return checkpoint_health(health).map(|()| sequence),
                Some(crate::runtime::RuntimeResponse::Error {
                    error: MidgeError::Busy(_),
                    ..
                }) => std::thread::sleep(Duration::from_millis(5).min(remaining(deadline)?)),
                Some(crate::runtime::RuntimeResponse::Error { error, .. }) => return Err(error),
                None => {
                    return Err(MidgeError::Timeout(
                        "writer handoff freeze timed out".into(),
                    ))
                }
                _ => {
                    return Err(MidgeError::Internal(
                        "unexpected handoff freeze response".into(),
                    ))
                }
            }
        }
    }

    fn await_ready(&self, attempt: &Record, deadline: &OperationDeadline) -> MidgeResult<Record> {
        let started = std::time::Instant::now();
        let mut poll = super::CUTOVER_POLL;
        loop {
            let record = self
                .mailbox
                .read(remaining(deadline)?)?
                .filter(|r| r.candidate == attempt.candidate && r.epoch == attempt.epoch)
                .ok_or_else(|| MidgeError::Busy("replacement withdrew before transfer".into()))?;
            if self.control.stopping.load(Ordering::Acquire)
                || record.expired(&self.opts.lease_clock())
                || record.phase == Phase::Cancelled
            {
                return Err(MidgeError::Busy("writer handoff cancelled".into()));
            }
            if record.phase == Phase::Ready {
                return Ok(record);
            }
            std::thread::park_timeout(poll.min(remaining(deadline)?));
            poll = super::next_cutover_poll(started, poll);
        }
    }
}

fn attempt_deadline(record: &Record, clock: &LeaseClock) -> OperationDeadline {
    OperationDeadline::from_budget(Duration::from_millis(
        u64::try_from(record.expires_ms.saturating_sub(clock.now_millis())).unwrap_or(0),
    ))
}

fn checkpoint_health(health: cntryl_midge_core::types::EngineHealth) -> MidgeResult<()> {
    use cntryl_midge_core::types::EngineHealth;
    match health {
        EngineHealth::Healthy => Ok(()),
        EngineHealth::WriteStalled | EngineHealth::Degraded => Err(MidgeError::Busy(
            "handoff is waiting for a healthy checkpoint".into(),
        )),
        EngineHealth::SalvageMode | EngineHealth::Corrupt => Err(MidgeError::Fenced(
            "handoff requires healthy storage".into(),
        )),
    }
}
