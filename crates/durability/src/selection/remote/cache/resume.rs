//! Recover selected cloud history and reserve fresh IDs in one control CAS.
//! A surviving cache must also prove its ancestry and complete private suffix.
//! Only that path can bridge an interrupted replacement of its old ROOT.
use super::super::checkpoints::CacheRead;
use super::super::{
    BlockingCloud, CacheReplay, Control, Handoff, ObjectMetadata, Purpose, ReplayBudget, Snapshot,
    StoragePrecondition,
};
use super::{
    check_fresh, claim_fresh, invalid, local, validate_claim, CacheClaim, CacheJournal, CacheLock,
    Catalog, ControlStore, Fs, FsLeaderStore, Identity, MidgeError, MidgeResult, Namespace,
    OperationDeadline, Root, Selected, StoreIo, Writer,
};
use crate::lease::{LeaderRecord, LeaderStore, LeaseClock, LeaseError};
use crate::selection::checkpoints::TransactionBounds;
use crate::selection::RecoveredWal;
use crate::wal::recovery::streaming::StreamingReplayLimits;
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    DEFAULT_STORAGE_IO_TIMEOUT,
};
use cntryl_midge_core::io::{FsError, FsPath};
use cntryl_midge_core::telemetry::recovery_phase::measure;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum CacheSource<'a> {
    Fresh(Option<&'a Handoff<'a>>),
    Existing(Namespace, &'a Root),
}

impl CacheSource<'_> {
    /// The previous writer can still be closing. Then this local selection
    /// and the cloud are from different moments, which is not damage.
    fn refusal(self, fs: &dyn Fs, error: MidgeError) -> MidgeError {
        let Self::Existing(_, read) = self else {
            return error;
        };
        let mismatch = matches!(
            error,
            MidgeError::Corruption(_) | MidgeError::Fenced(_) | MidgeError::WriteConflict(_)
        );
        if mismatch && local::read(fs, read.database).is_ok_and(|now| now != *read) {
            return MidgeError::LeaseHeld("the previous writer is still closing".into());
        }
        error
    }
}

fn require_empty(fs: &dyn Fs) -> MidgeResult<()> {
    if !fs
        .list_dir(&FsPath::new("."))
        .map_err(FsError::into_midge)?
        .is_empty()
    {
        return Err(MidgeError::CompatibilityError(
            "fresh cloud recovery requires an empty cache".into(),
        ));
    }
    Ok(())
}

// The control epoch can advance without publishing a new data generation.
// Allocate the next writer above that epoch and the previous root's ID ranges.
fn cache_successor(previous: &Root, owner: Identity, epoch: u64) -> MidgeResult<Root> {
    let mut next = Root {
        owner,
        epoch: epoch
            .checked_add(1)
            .ok_or(MidgeError::LeaseEpochExhausted)?,
        generation: previous
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("selection generation exhausted"))?,
        predecessor: previous.identity()?,
        publication: *uuid::Uuid::new_v4().as_bytes(),
        ..previous.clone()
    };
    next.extend(RESERVATION_BLOCK, 1024)?;
    Ok(next)
}

struct Takeover<'a> {
    fs: Arc<dyn Fs>,
    namespace: Namespace,
    cache: &'a Root,
    lease: Arc<FsLeaderStore>,
    previous_lease: LeaderRecord,
    lock: CacheLock,
}

impl<'a> Takeover<'a> {
    fn verify(
        fs: Arc<dyn Fs>,
        namespace: Namespace,
        cache: &'a Root,
        snapshot: &Snapshot,
        io: &StoreIo<'_>,
        read: CacheRead<'_>,
    ) -> MidgeResult<Self> {
        let CacheRead { limits, window, .. } = read;
        let lease = Arc::new(FsLeaderStore::with_timeout(
            fs.clone(),
            LeaseClock::default(),
            DEFAULT_STORAGE_IO_TIMEOUT,
        ));
        let previous_lease = lease
            .read_current()
            .map_err(MidgeError::from)?
            .ok_or_else(|| MidgeError::Fenced("missing private cache lease".into()))?;
        validate_claim(
            io,
            cache,
            &snapshot.root,
            Some(&previous_lease),
            limits.max_frame_bytes,
            window,
        )?;
        Catalog::read(fs.as_ref(), cache)?;
        let mut bounds = TransactionBounds::default();
        crate::selection::history::verify_bounded_suffix(
            fs.as_ref(),
            cache,
            snapshot.tip,
            &snapshot.catalog,
            limits.max_frame_bytes,
            |txn, row, replay| {
                if replay {
                    snapshot.catalog.admit_append(txn)?;
                    bounds.admit(txn, row, limits)?;
                }
                Ok(())
            },
        )?;
        // Reject an incompatible cache before creating a lock file. Verify
        // the same cut under the lock before staging any private WAL.
        let lock = CacheLock::acquire(fs.as_ref())?;
        let takeover = Self {
            fs,
            namespace,
            cache,
            lease,
            previous_lease,
            lock,
        };
        let current = takeover.lease.read_current().map_err(MidgeError::from)?;
        takeover
            .recheck(current.as_ref())
            .map_err(MidgeError::from)?;
        Ok(takeover)
    }

    fn recheck(&self, current: Option<&LeaderRecord>) -> Result<(), LeaseError> {
        let matches = self
            .lock
            .check()
            .and_then(|()| {
                let namespace = Namespace::read_local(self.fs.as_ref())?;
                let root = local::read(self.fs.as_ref(), self.cache.database)?;
                Ok(namespace == Some(self.namespace) && root == *self.cache)
            })
            .map_err(|e| LeaseError::Indeterminate(e.to_string()))?;
        if !matches || current != Some(&self.previous_lease) {
            return Err(LeaseError::AcquisitionFailed(
                "private cache changed".into(),
            ));
        }
        Ok(())
    }

    fn claim(
        self,
        owner: Identity,
        previous_epoch: u64,
        publish: impl FnOnce() -> MidgeResult<Writer>,
    ) -> MidgeResult<(Writer, CacheLock, CacheClaim<'a>)> {
        let mut outcome = None;
        // Exclude a delayed local writer from the last comparison through
        // local acquisition. A losing CAS must not change the local lease.
        let grant = self.lease.acquire_leadership_after_validation_and_publish(
            &hex::encode(owner),
            |current| {
                self.recheck(current)?;
                let installed = publish();
                let confirmed = installed.is_ok();
                outcome = Some(installed);
                if !confirmed {
                    return Err(LeaseError::AcquisitionFailed(
                        "unconfirmed cloud grant".into(),
                    ));
                }
                Ok(())
            },
            |_| Ok(()),
            previous_epoch,
        );
        let writer = outcome.transpose()?;
        let granted = grant.map_err(|e| e.into_writer_effect_error("private cache takeover"))?;
        let writer = writer.ok_or_else(|| invalid("missing cloud grant"))?;
        if granted.epoch != writer.current.epoch {
            return Err(MidgeError::Fenced("mismatched private cache grant".into()));
        }
        Ok((
            writer,
            self.lock,
            CacheClaim::Resume(self.cache, self.lease, self.namespace),
        ))
    }
}

impl ControlStore {
    // The selected prepare may hold the only copy of unlogged rows. Validate
    // every output against its pinned generation and digest before advancing
    // any frontier. Only the takeover CAS can install the resulting catalog.
    fn stage_pending(
        &self,
        snapshot: &mut Snapshot,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<ResourceReservation>> {
        if snapshot.catalog.pending_count() == 0 {
            return Ok(None);
        }
        let read_memory = memory.clone().into();
        for output in snapshot.catalog.pending_outputs() {
            output
                .clone()
                .bind_remote(&self.stores.sst, deadline, &read_memory)?;
        }
        let (mut next, (), charge) =
            snapshot
                .catalog
                .edit(&snapshot.root, &self.edit_memory, |catalog| {
                    while let Some(id) = catalog.next_pending() {
                        catalog.settle(id)?;
                    }
                    Ok(())
                })?;
        let io = self.io(deadline);
        for table in next.selected_tables() {
            table.check_remote(&io.sst)?;
        }
        next.stage_cloud_edit(&io.control, &snapshot.catalog, &mut snapshot.root)?;
        snapshot.catalog = next;
        Ok(Some(charge))
    }

    /// Start from shared history alone after cache loss or a clean release.
    /// Unpublished private writes on a different cache cannot be recovered.
    ///
    /// # Errors
    /// Requires an empty cache, a verified control selection, and a released
    /// or expired grant. A failed claim can leave an incomplete namespace.
    pub fn start_fresh_cache(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        self.open_fresh_cache(fs, owner, memory, deadline, None)
    }

    pub(in crate::selection::remote) fn open_fresh_cache(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        offer: Option<&Handoff<'_>>,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        require_empty(fs.as_ref())?;
        self.open_resident(fs, owner, memory, deadline, CacheSource::Fresh(offer))
    }

    /// Resume a drained cache after clean release, or a selected private
    /// suffix after lease expiry and skew. Recovery uploads each uncovered WAL prefix
    /// before the replacement writer can accept new work. Retain all files
    /// from the old cut, including any bytes beyond its selected active end.
    ///
    /// # Errors
    /// Refuses occupied or unrelated grants, divergent histories, insufficient
    /// memory and uncertain publication. Retry with the same cache after expiry.
    pub fn resume_cache(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        let namespace = Namespace::read_local(fs.as_ref())?
            .filter(|ns| ns.matches_local(self.database, true))
            .ok_or_else(|| invalid("foreign private cache"))?;
        let cache = local::read(fs.as_ref(), self.database)?;
        self.open_resident(
            fs,
            owner,
            memory,
            deadline,
            CacheSource::Existing(namespace, &cache),
        )
    }

    fn open_resident(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        source: CacheSource<'_>,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        self.open_cache(
            fs,
            owner,
            CacheRead {
                memory,
                limits: StreamingReplayLimits::local(),
                window: None,
            },
            deadline,
            source,
            |snapshot, io| snapshot.materialize(io, memory, None),
        )
    }

    /// Check every transaction against the startup allowance before changing
    /// the grant. Any returned checkpoint plan must finish before admission.
    ///
    /// # Errors
    /// Refuses invalid or occupied caches and uncheckpointable WAL units.
    pub fn open_checkpoint_cache(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        budget: ReplayBudget<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Writer, CacheJournal, CacheReplay)> {
        self.open_checkpoint_offer(fs, owner, budget, deadline, None)
    }

    pub(in crate::selection::remote) fn open_checkpoint_offer(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        budget: ReplayBudget<'_>,
        deadline: &OperationDeadline,
        offer: Option<&Handoff<'_>>,
    ) -> MidgeResult<(Writer, CacheJournal, CacheReplay)> {
        let cache;
        let source = if offer.is_some() {
            require_empty(fs.as_ref())?;
            CacheSource::Fresh(offer)
        } else if let Some(namespace) = Namespace::read_local(fs.as_ref())? {
            if !namespace.matches_local(self.database, true) {
                return Err(invalid("foreign private cache"));
            }
            cache = local::read(fs.as_ref(), self.database)?;
            CacheSource::Existing(namespace, &cache)
        } else {
            require_empty(fs.as_ref())?;
            CacheSource::Fresh(None)
        };
        self.open_cache(
            fs,
            owner,
            budget.read(),
            deadline,
            source,
            |snapshot, io| budget.prepare(snapshot, io),
        )
    }

    fn check_source(
        &self,
        owner: Identity,
        source: CacheSource<'_>,
        old: &Control,
        version: &ObjectMetadata,
        snapshot: &Snapshot,
    ) -> MidgeResult<()> {
        match source {
            // A directed offer pins the precise provider revision. Never
            // switch to an ordinary takeover if it has changed or expired.
            CacheSource::Fresh(Some(offer)) => return offer.verify(owner, old, version, snapshot),
            CacheSource::Fresh(None) => {}
            CacheSource::Existing(_, cache) => old.check_cache(cache, snapshot)?,
        }
        self.check_lease_available(old)
    }

    fn check_lease_available(&self, old: &Control) -> MidgeResult<()> {
        if old.expires != 0 && self.clock.now_millis() <= old.expires.saturating_add(self.skew) {
            return Err(MidgeError::LeaseHeld("control lease is still live".into()));
        }
        Ok(())
    }

    fn plan_cache_wal(
        &self,
        source: CacheSource<'_>,
        read: CacheRead<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        let CacheRead { limits, window, .. } = read;
        if !matches!(source, CacheSource::Fresh(None)) {
            return measure("wal_plan", || {
                self.read_for_replay(Purpose::Shared, deadline, limits, window)
            });
        }
        // An ordinary fresh cache has no private history or offer to prove.
        // Check the verified catalog and live grant before reading any WAL.
        self.while_selected(deadline, || {
            let (control, version, root, catalog) = self.read_catalog(Purpose::Shared, deadline)?;
            self.check_lease_available(&control)?;
            let snapshot = measure("wal_plan", || {
                self.verify_replay(root, catalog, deadline, limits, window)
            })?;
            Ok((control, version, snapshot))
        })
    }

    fn open_cache<T>(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        read: CacheRead<'_>,
        deadline: &OperationDeadline,
        source: CacheSource<'_>,
        replay: impl FnOnce(&Snapshot, &BlockingCloud<'_>) -> MidgeResult<T>,
    ) -> MidgeResult<(Writer, CacheJournal, T)> {
        if owner == [0; 16] {
            return Err(MidgeError::InvalidArgument("empty writer identity".into()));
        }
        let memory = read.memory;
        let io = self.io(deadline);
        let verify = || {
            let (old, version, snapshot) = self.plan_cache_wal(source, read, deadline)?;
            self.check_source(owner, source, &old, &version, &snapshot)?;
            let (takeover, offer) = match source {
                CacheSource::Fresh(offer) => (None, offer),
                CacheSource::Existing(namespace, cache) => {
                    let prior =
                        Takeover::verify(fs.clone(), namespace, cache, &snapshot, &io, read)?;
                    (Some(prior), None)
                }
            };
            Ok((old, version, snapshot, takeover, offer))
        };
        let (old, version, mut snapshot, takeover, offer) =
            verify().map_err(|error| source.refusal(fs.as_ref(), error))?;
        let existing = takeover.as_ref().map(|prior| prior.cache);

        let previous = snapshot.root;
        snapshot.root = cache_successor(&previous, owner, old.epoch)?;
        let mut pages = None;
        if let Some(prior) = &takeover {
            pages = self.stage_suffix(
                fs.as_ref(),
                prior.cache,
                old.namespace,
                &mut snapshot,
                memory,
                deadline,
            )?;
        }
        // Check private writes against the prepared cuts above. Materialize
        // only rows still uncovered by the proposed final family frontiers.
        let recovered_intents = snapshot.catalog.pending_count();
        let staging = self.stage_pending(&mut snapshot, memory, deadline)?;
        snapshot.root.validate_after(&previous)?;
        let recovered = measure("wal_replay", || replay(&snapshot, &io.wal))?;

        let attempt = *uuid::Uuid::new_v4().as_bytes();
        let prepared = local::CacheReservation {
            remote: &snapshot.root,
            catalog: &snapshot.catalog,
            memory: &self.edit_memory,
            previous: snapshot.tip,
            segment_floor: previous.segment_limit,
            sequence_floor: previous.sequence_limit,
        }
        .prepare(attempt, existing)?;
        let proposal = Control {
            selected: Selected::stage(&io.control, &snapshot.root)?,
            owner,
            epoch: snapshot.root.epoch,
            expires: self.expiration()?,
            handoff: None,
            recovering_cache: existing.map(Root::identity).transpose()?,
            ..old.successor()?
        };
        let publish = || {
            if let Some(offer) = offer {
                offer.check()?;
            }
            let condition = StoragePrecondition::IfMatch(version);
            // An incumbent resolves the outcome of its own directed handoff.
            if offer.is_some() {
                self.install(proposal, snapshot, &condition, deadline)
            } else {
                self.install_new(proposal, snapshot, &condition, deadline)
            }
        };
        let (mut writer, lock, claim) = if let Some(prior) = takeover {
            cntryl_midge_core::failpoints::fail_point!("midge::startup::before_cache_takeover");
            let claimed = prior.claim(owner, old.epoch, publish)?;
            cntryl_midge_core::failpoints::fail_point!(
                "midge::startup::after_cache_takeover_before_rebase"
            );
            claimed
        } else {
            // Recheck emptiness and exclude another creator before changing
            // cloud ownership. Only this attempt may finish the local claim.
            if let Some(offer) = offer {
                offer.check()?;
            }
            let (lock, claim) = claim_fresh(fs.as_ref(), self.database, attempt)?;
            let writer = publish()?;
            check_fresh(fs.as_ref(), &claim)?;
            (writer, lock, CacheClaim::Fresh(claim))
        };
        drop(staging);
        writer.retire_replaced(&previous, old.selected.clone(), pages);
        writer.recovered_intents = recovered_intents;
        writer.sequence_floor = previous.sequence_limit;
        writer.segment_floor = previous.segment_limit;
        let local_fs = fs.clone();
        let journal = writer.bind_cache(fs, prepared, lock, claim)?;
        if existing.is_some() {
            // Clear the transition proof before issuing a new acknowledgement.
            writer.renew(deadline)?;
        }
        writer.check_cache_binding(&journal, &local_fs)?;
        Ok((writer, journal, recovered))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::selection::{tests::cache::append_one, Genesis};
    use cntryl_midge_core::simulation::{clock::SimulatedClock, crash_fs::CrashDevice};
    use cntryl_midge_storage::cloud::CloudStorage;
    use cntryl_midge_storage::object_store::{Schedule, SimulatedObjectStore};
    use std::time::Duration;

    #[test]
    fn should_report_a_held_lease_when_the_old_writer_finishes_closing_during_a_reopen(
    ) -> MidgeResult<()> {
        // Arrange: this reopen read the local selection before the old writer
        // uploaded its last rows and released the cloud lease.
        let provider = SimulatedObjectStore::versioned(Schedule::Eager);
        let store = ControlStore::new(
            Arc::new(CloudStorage::new(Arc::new(provider.process()), "db".into())),
            [1; 16],
            Arc::new(SimulatedClock::new()),
            Duration::from_secs(30),
            Duration::ZERO,
        )?;
        let genesis = Genesis {
            database: [1; 16],
            owner: [3; 16],
            epoch: 1,
            publication: [4; 16],
            sequence_limit: 16,
            segment_limit: 4,
        };
        let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
        let memory = ResourceBudget::new(1024 * 1024);
        let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
        let mut writer = store.initialize([2; 16], genesis, &deadline)?;
        let worker = writer
            .start_cache(fs.clone(), [5; 16])?
            .into_writer(memory.clone())?;
        append_one(worker.as_ref(), 1);
        let namespace = Namespace::read_local(fs.as_ref())?.expect("claimed cache");
        let outdated = local::read(fs.as_ref(), store.database)?;
        writer.drain_cache(&memory, &deadline)?;
        drop(worker);
        writer.release(&deadline)?;

        // Act
        let source = CacheSource::Existing(namespace, &outdated);
        let early = store.open_resident(fs.clone(), [6; 16], &memory, &deadline, source);
        let again = store.resume_cache(fs, [7; 16], &memory, &deadline);

        // Assert
        let early = early.map(drop);
        assert!(matches!(early, Err(MidgeError::LeaseHeld(_))), "{early:?}");
        again.map(drop)
    }
}
