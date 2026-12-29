//! Recover selected cloud history and reserve fresh IDs in one control CAS.
//! A surviving cache must also prove its ancestry and complete private suffix.
//! Only that path can bridge an interrupted replacement of its old ROOT.
use super::super::{Control, Handoff, Snapshot, StoragePrecondition};
use super::{
    check_fresh, claim_fresh, invalid, local, validate_claim, BlockingCloud, CacheClaim,
    CacheJournal, CacheLock, Catalog, ControlStore, Fs, FsLeaderStore, Identity, MidgeError,
    MidgeResult, Namespace, OperationDeadline, Root, Selected, Writer,
};
use crate::lease::{LeaderRecord, LeaderStore, LeaseClock, LeaseError};
use crate::selection::RecoveredWal;
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    DEFAULT_STORAGE_IO_TIMEOUT,
};
use cntryl_midge_core::io::{FsError, FsPath};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum CacheSource<'a> {
    Fresh(Option<&'a Handoff<'a>>),
    Existing(Namespace, &'a Root),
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
        io: &BlockingCloud<'_>,
    ) -> MidgeResult<Self> {
        let lease = Arc::new(FsLeaderStore::with_timeout(
            fs.clone(),
            LeaseClock::default(),
            DEFAULT_STORAGE_IO_TIMEOUT,
        ));
        let previous_lease = lease
            .read_current()
            .map_err(MidgeError::from)?
            .ok_or_else(|| MidgeError::Fenced("missing private cache lease".into()))?;
        validate_claim(io, cache, &snapshot.root, Some(&previous_lease))?;
        Catalog::read(fs.as_ref(), cache)?;
        crate::selection::history::cache_suffix(
            fs.as_ref(),
            cache,
            snapshot.tip,
            &snapshot.catalog,
            |txn, _| snapshot.catalog.admit_append(txn),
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
            CacheClaim::Resume(self.cache, self.lease),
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
        fs: &Arc<dyn Fs>,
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
                .bind_remote(fs.clone(), self.cloud.clone(), deadline, &read_memory)?;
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
        let io = BlockingCloud::new(&self.cloud, deadline);
        for table in next.selected_tables() {
            table.check_remote(&io)?;
        }
        next.stage_cloud_edit(&io, &snapshot.catalog, &mut snapshot.root)?;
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
        if !fs
            .list_dir(&FsPath::new("."))
            .map_err(FsError::into_midge)?
            .is_empty()
        {
            return Err(MidgeError::CompatibilityError(
                "fresh cloud recovery requires an empty cache".into(),
            ));
        }
        self.open_cache(fs, owner, memory, deadline, CacheSource::Fresh(offer))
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
        self.open_cache(
            fs,
            owner,
            memory,
            deadline,
            CacheSource::Existing(namespace, &cache),
        )
    }

    fn open_cache(
        &self,
        fs: Arc<dyn Fs>,
        owner: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        source: CacheSource<'_>,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        if owner == [0; 16] {
            return Err(MidgeError::InvalidArgument("empty writer identity".into()));
        }
        let (old, version, mut snapshot) = self.recover(deadline)?;
        let (existing, offer) = match source {
            CacheSource::Fresh(offer) => (None, offer),
            CacheSource::Existing(namespace, cache) => {
                old.check_cache(cache, &snapshot)?;
                (Some((namespace, cache)), None)
            }
        };
        if let Some(offer) = offer {
            // A directed offer pins the precise provider revision. Never
            // switch to an ordinary takeover if it has changed or expired.
            offer.verify(owner, &old, &version, &snapshot)?;
        } else if old.expires != 0
            && self.clock.now_millis() <= old.expires.saturating_add(self.skew)
        {
            return Err(MidgeError::Busy("control lease is still live".into()));
        }
        let io = BlockingCloud::new(&self.cloud, deadline);
        let takeover = existing
            .map(|(namespace, cache)| {
                Takeover::verify(fs.clone(), namespace, cache, &snapshot, &io)
            })
            .transpose()?;

        let previous = snapshot.root;
        snapshot.root = cache_successor(&previous, owner, old.epoch)?;
        if let Some(prior) = &takeover {
            self.stage_suffix(fs.as_ref(), prior.cache, &mut snapshot, memory, deadline)?;
        }
        // Check private writes against the prepared cuts above. Materialize
        // only rows still uncovered by the proposed final family frontiers.
        let staging = self.stage_pending(&mut snapshot, &fs, memory, deadline)?;
        snapshot.root.validate_after(&previous)?;
        let recovered = snapshot.materialize(&io, memory)?;

        let attempt = *uuid::Uuid::new_v4().as_bytes();
        let prepared = local::CacheReservation {
            remote: &snapshot.root,
            catalog: &snapshot.catalog,
            memory: &self.edit_memory,
            previous: snapshot.tip,
            segment_floor: previous.segment_limit,
            sequence_floor: previous.sequence_limit,
        }
        .prepare(attempt, existing.map(|(_, cache)| cache))?;
        let proposal = Control {
            selected: Selected::stage(&io, &snapshot.root)?,
            owner,
            epoch: snapshot.root.epoch,
            expires: self.expiration()?,
            handoff: None,
            recovering_cache: existing.map(|(_, cache)| cache.identity()).transpose()?,
            ..old.successor()?
        };
        let publish = || {
            if let Some(offer) = offer {
                offer.check()?;
            }
            self.install(
                proposal,
                snapshot,
                &StoragePrecondition::IfMatch(version),
                deadline,
            )
        };
        let (mut writer, lock, claim) = if let Some(prior) = takeover {
            prior.claim(owner, old.epoch, publish)?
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
