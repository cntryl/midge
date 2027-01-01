//! A campaign: one simulated world, the engine running in it, the ops that
//! drive it, and the recovery points a finding replays from.

use crate::config::Config;
use crate::workload::{Durability, Op, DEFAULT, KEYS};
use cntryl_midge::__internal::io::{Fs, FsPath};
use cntryl_midge::__internal::simulation::{
    Commit, CrashDevice, Decision, Fate, Fault, FaultEffect, FaultError, FaultId, FaultOp,
    Histories, Key, Recovery, Schedule, SimulatedClock, SimulatedObjectStore, StoreImage,
    Violation, FAILURE_MESSAGE,
};
use cntryl_midge::{Clock, Engine, MidgeError, OpenOptions, Query, TransactionMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "failpoints")]
#[path = "publication_replay.rs"]
mod publication_replay;

/// How many times a faulting store's campaign restarts a process whose open
/// the store's faults refused, as an operator would.
const ATTEMPTS: usize = 8;
/// A fixed bound on completing admitted cloud publication work.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// The local lease's mutation lock. #811: a completed release's unlink is not
/// made durable, so a power loss can bring the lock back and block every
/// later open.
pub(crate) const LEASE_LOCK: &str = ".midge_leader.lock";

fn is_local_wal(name: &str) -> bool {
    name.strip_prefix("WAL-")
        .is_some_and(|id| id.len() == 20 && id.bytes().all(|byte| byte.is_ascii_digit()))
}

/// What a campaign found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FindingKind {
    /// Recovered data no allowed history explains.
    Data(Violation),
    /// This WAL segment name was durably given to a file a second time.
    SegmentReuse(String),
    /// The engine refused to open after a crash it must survive, or to read
    /// what it recovered.
    Refused(String),
}

impl FindingKind {
    pub(crate) fn same_class(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

/// A recovery point: everything a replay needs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Image {
    #[serde(skip)]
    pub(crate) files: BTreeMap<String, Vec<u8>>,
    pub(crate) history: Histories,
    families: Vec<String>,
    names: BTreeMap<String, u64>,
    /// Values written so far, so replayed writes stay distinct.
    values: u64,
    /// The operations after this point, after the recovery itself.
    pub(crate) remaining: Vec<Op>,
    #[cfg(feature = "failpoints")]
    #[serde(default)]
    publication: Option<publication_replay::Schedule>,
    /// How the engine stopped before this point, so a replay recovers and
    /// judges the same way.
    pub(crate) stop: Stop,
    /// The lease clock's reading, so a replay never sees a lease record
    /// stamped in its future.
    lease_clock_millis: u64,
    /// The object store's contents and request counts.
    store: StoreImage,
    /// The workload's seed, which also draws the store's fates.
    seed: u64,
    /// How the campaign ran, so a replay runs and judges the same way.
    config: Config,
}

#[derive(Debug, Clone)]
pub(crate) struct Finding {
    pub(crate) kind: FindingKind,
    pub(crate) seed: u64,
    pub(crate) workload: Vec<Op>,
    pub(crate) image: Image,
}

/// How the engine stopped before a recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Stop {
    Clean,
    ProcessCrash,
    PowerLoss,
    /// A process crash, then a takeover by a process with an empty cache.
    FreshCache,
    /// A clean shutdown, then a power loss that keeps nothing unsynced.
    PowerLossAfterShutdown,
}

impl Stop {
    /// Whether the stopping process died rather than shut down.
    fn crashes_process(self) -> bool {
        !matches!(self, Self::Clean | Self::PowerLossAfterShutdown)
    }

    /// Whether the device lost power, dropping what was not durable.
    fn loses_power(self) -> bool {
        matches!(self, Self::PowerLoss | Self::PowerLossAfterShutdown)
    }

    /// What the next process recovers from.
    pub(crate) fn recovery(self) -> Recovery {
        if self == Self::FreshCache {
            Recovery::FreshCache
        } else {
            Recovery::SurvivingCache
        }
    }
}

pub(crate) struct Campaign {
    device: CrashDevice,
    /// The object store every process of this campaign shares.
    store: SimulatedObjectStore,
    /// The current process's view of the store.
    view: SimulatedObjectStore,
    /// The workload's seed, which draws the store's fates.
    seed: u64,
    /// The lease clock every process of this campaign reads.
    clock: SimulatedClock,
    named: tempfile::TempDir,
    engine: Option<Engine>,
    history: Histories,
    families: Vec<String>,
    /// Names given before this device, when replaying an image.
    names_before: BTreeMap<String, u64>,
    /// Names the device gave while restoring an image's files.
    restored_names: BTreeMap<String, u64>,
    values: u64,
    images: Vec<Image>,
    /// Resurrected lease mutation locks removed after power loss.
    stale_lease_locks: usize,
    #[cfg(feature = "failpoints")]
    publication: Option<publication_replay::Schedule>,
    config: Config,
}

impl Campaign {
    pub(crate) fn new(config: Config, seed: u64) -> Self {
        Self::from_image(&Image {
            files: BTreeMap::new(),
            history: Histories::new(BTreeMap::new(), BTreeSet::from([DEFAULT.to_string()])),
            families: vec![DEFAULT.to_string()],
            names: BTreeMap::new(),
            values: 0,
            remaining: Vec::new(),
            #[cfg(feature = "failpoints")]
            publication: None,
            stop: Stop::Clean,
            lease_clock_millis: 0,
            store: SimulatedObjectStore::versioned(Schedule::Eager).image(),
            seed,
            config,
        })
    }

    fn from_image(image: &Image) -> Self {
        image.config.validate();
        let device = CrashDevice::with_files(&image.files);
        let restored_names = device.names_ever();
        let clock = SimulatedClock::new();
        clock.advance_to(image.lease_clock_millis);
        let store =
            SimulatedObjectStore::from_image(image.config.schedule(image.seed), &image.store);
        Self {
            device,
            view: store.process(),
            store,
            seed: image.seed,
            clock,
            named: tempfile::tempdir().expect("named directory"),
            engine: None,
            history: image.history.clone(),
            families: image.families.clone(),
            names_before: image.names.clone(),
            restored_names,
            values: image.values,
            images: Vec::new(),
            stale_lease_locks: 0,
            #[cfg(feature = "failpoints")]
            publication: image.publication,
            config: image.config,
        }
    }

    fn options(&self) -> OpenOptions {
        let root: Arc<dyn Fs> = Arc::new(self.device.fs());
        let builder = self
            .config
            .mode
            .open_builder(self.named.path(), &self.view)
            .background_compaction_for_testing(false)
            .lease_ttl(self.config.lease_ttl())
            .lease_clock_for_testing(Arc::new(self.clock.clone()))
            .filesystem_for_testing(root);
        #[cfg(feature = "failpoints")]
        let builder = builder.fast_cloud_retries_for_testing();
        #[cfg(feature = "failpoints")]
        let builder = if self.publication.is_some() {
            builder.compaction_concurrency_for_testing(2)
        } else {
            builder
        };
        builder.build().expect("open options")
    }
    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("engine is open")
    }

    /// Names durably given so far, over every device this history used.
    fn names(&self) -> BTreeMap<String, u64> {
        let mut names = self.names_before.clone();
        for (name, count) in self.device.names_ever() {
            let restored = self.restored_names.get(&name).copied().unwrap_or(0);
            *names.entry(name).or_default() += count - restored;
        }
        names
    }

    fn reused_segment(&self) -> Option<String> {
        self.names()
            .into_iter()
            .find_map(|(name, count)| (count > 1 && is_local_wal(&name)).then_some(name))
    }

    /// Record a recovery point for replay.
    fn snapshot(&mut self, remaining: &[Op], stop: Stop) {
        let image = Image {
            files: self.device.files(),
            history: self.history.clone(),
            families: self.families.clone(),
            names: self.names(),
            values: self.values,
            remaining: remaining.to_vec(),
            #[cfg(feature = "failpoints")]
            publication: self.publication,
            stop,
            lease_clock_millis: self.clock.now_millis(),
            store: self.store.image(),
            seed: self.seed,
            config: self.config,
        };
        self.images.push(image);
    }

    /// The recovery point a replay of `kind` starts from: the latest one, or
    /// for a reused segment name the latest before the reuse. The first
    /// point precedes the workload, so one always exists.
    fn image_for(&self, kind: &FindingKind) -> Image {
        self.images
            .iter()
            .rev()
            .find(|image| match kind {
                FindingKind::SegmentReuse(name) => image.names.get(name).copied().unwrap_or(0) <= 1,
                FindingKind::Data(_) | FindingKind::Refused(_) => true,
            })
            .cloned()
            .expect("the first recovery point precedes every finding")
    }

    /// Reopen after `stop`, then judge what recovery kept.
    pub(crate) fn recover(&mut self, stop: Stop) -> Result<(), FindingKind> {
        self.device.disarm_faults();
        if stop.crashes_process() {
            // The restarted process's clock runs past the dead one's lease,
            // beyond the TTL and the default skew allowance of half the TTL,
            // so it takes the lease over at once (#835).
            self.clock.advance(self.config.lease_ttl() * 2);
            self.view = self.store.process();
        }
        let mut opened = self.open(stop);
        let mut attempts = 1;
        let mut refused_by_store = false;
        while let Err(error) = &opened {
            // A refusal the store's faults caused is retried by a new
            // process; one it left holding the lease is taken over.
            let message = error.to_string();
            refused_by_store |= message.contains(FAILURE_MESSAGE);
            let retry = message.contains(FAILURE_MESSAGE)
                || (refused_by_store && matches!(error, cntryl_midge::MidgeError::LeaseHeld(_)));
            if !self.config.faulting() || !retry || attempts == ATTEMPTS {
                break;
            }
            attempts += 1;
            self.view.process_crash();
            self.view = self.store.process();
            self.clock.advance(self.config.lease_ttl() * 2);
            opened = self.open(stop);
        }
        let engine = opened.map_err(|error| FindingKind::Refused(error.to_string()))?;
        self.engine = Some(engine);
        self.verify(stop)?;
        self.reused_segment()
            .map_or(Ok(()), |reuse| Err(FindingKind::SegmentReuse(reuse)))
    }

    /// Wait for admitted publication work, including retries, to complete.
    fn settle(&self) -> Result<(), FindingKind> {
        let deadline = std::time::Instant::now() + SETTLE_LIMIT;
        loop {
            let metrics = self
                .engine()
                .metrics()
                .get_runtime_metrics()
                .map_err(|error| FindingKind::Refused(format!("publication metrics: {error}")))?;
            if metrics.pending_cloud_uploads == 0 && metrics.wal_pending_writes == 0 {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(FindingKind::Refused(format!(
                    "cloud publication did not complete: {} uploads, {} WAL writes",
                    metrics.pending_cloud_uploads, metrics.wal_pending_writes
                )));
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn check_operation(
        &self,
        operation: &str,
        result: Result<(), MidgeError>,
    ) -> Result<(), FindingKind> {
        match result {
            Ok(()) => Ok(()),
            // A rejected or timed-out upload may not exist at the provider.
            // Its missing readback is a safe refusal, not an ACK or a flush:
            // recovery must still satisfy the complete acknowledged history.
            Err(MidgeError::Corruption(message))
                if self.config.faulting()
                    && message == "uploaded immutable object is absent"
                    && self.store.trace().iter().any(|(request, fate)| {
                        request.operation == cntryl_midge::__internal::simulation::Operation::Put
                            && matches!(fate, Fate::Late | Fate::FailBefore(_))
                    }) =>
            {
                Ok(())
            }
            // A commit admission stall is a definite pre-WAL refusal. The
            // history already records this commit as unacknowledged; only
            // acknowledged writes constrain crash recovery.
            Err(MidgeError::WriteStall(_)) if operation == "commit" => Ok(()),
            Err(error)
                if self.config.faulting()
                    && (error.to_string().contains(FAILURE_MESSAGE)
                        || (matches!(
                            error,
                            MidgeError::NoSpace(_) | MidgeError::WriteStall(_)
                        ) && self
                            .store
                            .trace()
                            .iter()
                            .any(|(_, fate)| *fate != Fate::Normal))) =>
            {
                Ok(())
            }
            Err(error) => Err(FindingKind::Refused(format!("{operation}: {error}"))),
        }
    }

    pub(crate) fn failed_segment_uploads(&self, segment: u64) -> usize {
        let suffix = format!("wal/{segment:020}-*");
        self.store
            .trace()
            .iter()
            .filter(|(request, fate)| {
                request.operation == cntryl_midge::__internal::simulation::Operation::Put
                    && request.key.ends_with(&suffix)
                    && matches!(fate, Fate::FailBefore(_) | Fate::FailAfter(_))
            })
            .count()
    }

    /// Open the engine, clearing a lease mutation lock resurrected by
    /// power loss as an operator would (#811).
    fn open(&mut self, stop: Stop) -> Result<Engine, cntryl_midge::MidgeError> {
        loop {
            match Engine::open(self.options()) {
                Err(error) if stop.loses_power() && self.config.clear_stale_lease_lock => {
                    let message = error.to_string();
                    if !message.contains(LEASE_LOCK) {
                        return Err(error);
                    }
                    self.stale_lease_locks += 1;
                    self.device
                        .fs()
                        .remove_file(&FsPath::new(LEASE_LOCK))
                        .expect("remove the stale coordination lock");
                }
                opened => return opened,
            }
        }
    }

    /// Read every key the workload can write, in every family recovery
    /// holds, and judge it.
    fn verify(&mut self, stop: Stop) -> Result<(), FindingKind> {
        let engine = self.engine();
        let handles = engine.list_column_families().expect("list families");
        let families: BTreeSet<String> = handles
            .iter()
            .map(|family| family.name().to_string())
            .collect();
        let mut observed = BTreeMap::new();
        for handle in &handles {
            let tx = engine
                .begin_tx(handle.id(), TransactionMode::ReadOnly)
                .expect("read");
            let rows = tx
                .scan(&Query::new())
                .and_then(cntryl_midge::ScanIterator::try_collect)
                .map_err(|error| {
                    FindingKind::Refused(format!("complete recovery scan: {error}"))
                })?;
            if !rows.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                return Err(FindingKind::Refused(
                    "recovery scan duplicated or reordered keys".into(),
                ));
            }
            for key in 0..KEYS {
                let value = tx
                    .get(&[key])
                    .map_err(|error| FindingKind::Refused(format!("read: {error}")))?;
                let scanned = rows
                    .iter()
                    .find(|(candidate, _)| candidate.as_ref() == [key])
                    .map(|(_, value)| value.clone());
                if value != scanned {
                    return Err(FindingKind::Refused(format!(
                        "point read and scan disagree for {key}"
                    )));
                }
            }
            for (key, value) in rows {
                observed.insert((handle.name().to_string(), key.to_vec()), value.to_vec());
            }
        }
        self.history
            .check(stop.recovery(), observed, families)
            .map_err(FindingKind::Data)
    }

    fn family(&self, family: usize) -> String {
        self.families[family.min(self.families.len() - 1)].clone()
    }

    pub(crate) fn write(
        &mut self,
        family: usize,
        key: u8,
        delete: bool,
        durability: Durability,
    ) -> Result<bool, FindingKind> {
        let family = self.family(family);
        self.values += 1;
        let value = (!delete).then(|| format!("v{}", self.values).into_bytes());
        let engine = self.engine();
        let handle = engine.get_column_family(&family).expect("family exists");
        let committed = engine
            .begin_tx(handle.id(), TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                match &value {
                    Some(value) => tx.put(vec![key], value.clone(), None)?,
                    None => tx.delete(vec![key])?,
                }
                tx.commit(durability.write_options())
            });
        let acknowledged = committed.is_ok();
        let id = self.history.commit(Commit {
            family,
            writes: vec![(vec![key], value)],
            logging: durability.logging(),
            acknowledged,
        });
        if acknowledged && durability == Durability::Sync {
            self.history.synced(id);
        }
        self.check_operation("commit", committed.map(drop))?;
        Ok(acknowledged)
    }

    /// Flush `family`; the history counts it flushed only if the flush
    /// succeeded.
    pub(crate) fn flush(&mut self, family: usize) -> cntryl_midge::MidgeResult<()> {
        let name = self.family(family);
        let engine = self.engine();
        let handle = engine.get_column_family(&name).expect("family exists");
        engine.flush_cf(&handle)?;
        self.history.flushed(&name);
        Ok(())
    }

    /// Fail a later device call; see [`Fault`].
    pub(crate) fn inject(&self, fault: Fault) -> FaultId {
        self.device.inject(fault)
    }

    pub(crate) fn fired(&self, fault: FaultId) -> bool {
        self.device.fired(fault)
    }

    /// The process dies: it reaches neither its device nor the store again.
    pub(crate) fn crash_process(&mut self) {
        self.device.process_crash();
        self.view.process_crash();
        drop(self.engine.take());
    }

    /// The process dies and the device loses power, keeping the
    /// alternatives `choose` picks.
    pub(crate) fn lose_power_with(&mut self, choose: impl FnMut(&Decision) -> usize) {
        self.crash_process();
        self.device.power_loss_with(choose);
    }

    /// Whether the last recovery served `key`.
    pub(crate) fn served(&self, key: &Key) -> bool {
        self.history.local_keys().contains(key)
    }

    /// Stop the engine by `stop`, record the recovery point, and recover.
    fn restart(
        &mut self,
        stop: Stop,
        remaining: &[Op],
        power_seed: u64,
    ) -> Result<(), FindingKind> {
        assert!(
            stop.recovery() != Recovery::FreshCache || self.config.mode.has_fresh_cache_takeovers(),
            "{:?} has no fresh-cache takeovers",
            self.config.mode
        );
        if stop.crashes_process() {
            self.crash_process();
            if stop.loses_power() {
                self.device.power_loss(power_seed);
            }
            if stop.recovery() == Recovery::FreshCache {
                // A new host's disk has given no names yet.
                self.names_before = BTreeMap::new();
                self.device = CrashDevice::new();
                self.restored_names = BTreeMap::new();
            }
        } else {
            let mut engine = self.engine.take().expect("engine is open");
            let shutdown = engine.shutdown(Duration::from_secs(10));
            if shutdown.is_ok() {
                self.history.shut_down();
            }
            self.check_operation("clean restart shutdown", shutdown)?;
            drop(engine);
            if stop.loses_power() {
                self.device.process_crash();
                self.device.power_loss_with(|_| 0);
            }
        }
        self.snapshot(remaining, stop);
        self.recover(stop)
    }

    pub(crate) fn apply(&mut self, op: &Op, remaining: &[Op]) -> Result<(), FindingKind> {
        match op {
            Op::Put {
                family,
                key,
                durability,
            } => {
                self.write(*family, *key, false, *durability)?;
            }
            Op::Delete {
                family,
                key,
                durability,
            } => {
                self.write(*family, *key, true, *durability)?;
            }
            Op::Flush { family } => {
                let result = self.flush(*family);
                self.check_operation("flush", result)?;
            }
            Op::Compact => {
                self.check_operation("compaction", self.engine().compact_all())?;
            }
            Op::CreateFamily => {
                let name = format!("family-{}", self.families.len());
                match self.engine().create_column_family(&name) {
                    Ok(_) => {
                        self.history.create_family(&name);
                        self.families.push(name);
                    }
                    Err(error) => self.check_operation("create family", Err(error))?,
                }
            }
            Op::CleanRestart => self.restart(Stop::Clean, remaining, 0)?,
            Op::ProcessCrash => self.restart(Stop::ProcessCrash, remaining, 0)?,
            Op::PowerLoss { seed } => self.restart(Stop::PowerLoss, remaining, *seed)?,
            Op::FreshCache => self.restart(Stop::FreshCache, remaining, 0)?,
            Op::PowerLossAfterShutdown => {
                self.restart(Stop::PowerLossAfterShutdown, remaining, 0)?;
            }
            Op::LandLate => {
                let _ = self.store.land_late_effects();
            }
            Op::Settle => self.settle()?,
            Op::FailWalRemoval { nth } => {
                if let Some(path) = self
                    .device
                    .files()
                    .into_keys()
                    .filter(|name| is_local_wal(name))
                    .rev()
                    .nth(usize::try_from(nth.saturating_sub(1)).unwrap_or(usize::MAX))
                {
                    let _ = self.inject(Fault {
                        op: FaultOp::RemoveFile,
                        path,
                        nth: 1,
                        effect: FaultEffect::Before,
                        error: FaultError::Io,
                    });
                }
            }
        }
        self.reused_segment()
            .map_or(Ok(()), |reuse| Err(FindingKind::SegmentReuse(reuse)))
    }

    /// Run `workload` and a final clean restart from the recovery point
    /// `campaign` holds; return the first finding.
    fn drive(&mut self, workload: &[Op], stop: Stop) -> Result<(), FindingKind> {
        self.recover(stop)?;
        let mut full = workload.to_vec();
        full.push(Op::CleanRestart);
        for (step, op) in full.iter().enumerate() {
            self.apply(op, &full[step + 1..])?;
        }
        let mut engine = self.engine.take().expect("engine is open");
        let shutdown = engine.shutdown(Duration::from_secs(10));
        self.check_operation("final shutdown", shutdown)
    }

    /// Run `workload` on a fresh device; return the first finding.
    pub(crate) fn run(seed: u64, workload: &[Op], config: Config) -> Result<(), Box<Finding>> {
        let mut campaign = Self::new(config, seed);
        campaign.snapshot(workload, Stop::Clean);
        campaign.drive(workload, Stop::Clean).map_err(|kind| {
            Box::new(Finding {
                image: campaign.image_for(&kind),
                kind,
                seed,
                workload: workload.to_vec(),
            })
        })
    }

    /// Replay an image from its recovery point; return what it finds.
    pub(crate) fn replay(image: &Image) -> Result<(), FindingKind> {
        #[cfg(feature = "failpoints")]
        if let Some(schedule) = image.publication {
            return Self::replay_publication(image, schedule).map(|_| ());
        }
        let mut campaign = Self::from_image(image);
        campaign.drive(&image.remaining, image.stop)
    }
}
