//! A private suffix is sealed at its last selected byte. Stage the entire
//! chain first, then select it and a fresh reservation in one control CAS.
//! Until private ROOT is durable, the control identifies the old cut so
//! another restart can finish the transition without publishing it twice.
use super::super::{Control, ObjectMetadata, Snapshot, StoragePrecondition};
use super::{
    history, invalid, local, validate_claim, BlockingCloud, CacheJournal, Catalog, ControlStore,
    Fs, FsLeaderStore, Identity, MidgeError, MidgeResult, Namespace, OperationDeadline, Root,
    Selected, Writer,
};
use crate::lease::{LeaderRecord, LeaderStore, LeaseClock, LeaseError};
use crate::selection::{recovery::materialize, RecoveredWal};
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    DEFAULT_STORAGE_IO_TIMEOUT,
};
use std::sync::Arc;

struct Takeover<'a> {
    fs: Arc<dyn Fs>,
    namespace: Namespace,
    cache: &'a Root,
    lease: Arc<FsLeaderStore>,
    previous_lease: LeaderRecord,
    deadline: &'a OperationDeadline,
}

impl Takeover<'_> {
    fn claim(
        &self,
        store: &ControlStore,
        old: &Control,
        version: ObjectMetadata,
        snapshot: Snapshot,
    ) -> MidgeResult<Writer> {
        let io = BlockingCloud::new(&store.cloud, self.deadline);
        let owner = snapshot.root.owner;
        let epoch = snapshot.root.epoch;
        let proposal = Control {
            selected: Selected::stage(&io, &snapshot.root)?,
            owner,
            epoch,
            expires: store.expiration()?,
            recovering_cache: Some(self.cache.identity()?),
            ..old.successor()?
        };
        let mut outcome = None;
        // Exclude a delayed local writer from the last comparison through
        // local acquisition. A losing CAS must not change the local lease.
        let grant = self.lease.acquire_leadership_after_validation_and_publish(
            &hex::encode(owner),
            |current| {
                let matches = Namespace::read_local(self.fs.as_ref())
                    .and_then(|namespace| {
                        let root = local::read(self.fs.as_ref(), store.database)?;
                        Ok(namespace == Some(self.namespace) && root == *self.cache)
                    })
                    .map_err(|e| LeaseError::Indeterminate(e.to_string()))?;
                if !matches || current != Some(&self.previous_lease) {
                    return Err(LeaseError::AcquisitionFailed(
                        "private cache changed".into(),
                    ));
                }
                let installed = store.install(
                    proposal,
                    snapshot,
                    &StoragePrecondition::IfMatch(version),
                    self.deadline,
                );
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
            old.epoch,
        );
        let writer = outcome.transpose()?;
        let granted = grant.map_err(|e| e.into_writer_effect_error("private cache takeover"))?;
        if granted.epoch != epoch {
            return Err(MidgeError::Fenced("mismatched private cache grant".into()));
        }
        writer.ok_or_else(|| invalid("missing cloud grant"))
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
        if owner == [0; 16] {
            return Err(MidgeError::InvalidArgument("empty writer identity".into()));
        }
        let namespace = Namespace::read_local(fs.as_ref())?
            .filter(|ns| ns.matches_local(self.database, true))
            .ok_or_else(|| invalid("foreign private cache"))?;
        let cache = local::read(fs.as_ref(), self.database)?;
        let (old, version, mut snapshot) = self.recover(deadline)?;
        old.check_cache(&cache, &snapshot)?;
        if old.expires != 0 && self.clock.now_millis() <= old.expires.saturating_add(self.skew) {
            return Err(MidgeError::Busy("control lease is still live".into()));
        }
        let io = BlockingCloud::new(&self.cloud, deadline);
        let lease = Arc::new(FsLeaderStore::with_timeout(
            fs.clone(),
            LeaseClock::default(),
            DEFAULT_STORAGE_IO_TIMEOUT,
        ));
        let previous_lease = lease
            .read_current()
            .map_err(MidgeError::from)?
            .ok_or_else(|| MidgeError::Fenced("missing private cache lease".into()))?;
        validate_claim(&io, &cache, &snapshot.root, Some(&previous_lease))?;
        Catalog::read(fs.as_ref(), &cache)?;
        crate::selection::history::cache_suffix(
            fs.as_ref(),
            &cache,
            snapshot.tip,
            &snapshot.catalog,
            |txn, _| snapshot.catalog.admit_append(txn),
        )?;

        let previous = snapshot.root.clone();
        snapshot.root.owner = owner;
        snapshot.root.epoch = old
            .epoch
            .checked_add(1)
            .ok_or(MidgeError::LeaseEpochExhausted)?;
        snapshot.root.generation = previous
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("selection generation exhausted"))?;
        snapshot.root.predecessor = previous.identity()?;
        snapshot.root.publication = *uuid::Uuid::new_v4().as_bytes();
        snapshot.root.extend(RESERVATION_BLOCK, 1024)?;
        self.stage_suffix(fs.as_ref(), &cache, &mut snapshot, memory, deadline)?;
        // Check private writes against the prepared cuts above. Materialize
        // only rows still uncovered by the proposed final family frontiers.
        let staging = self.stage_pending(&mut snapshot, &fs, memory, deadline)?;
        snapshot.root.validate_after(&previous)?;
        let recovered = materialize(memory, |visit| {
            let tip = history::walk(&io, &snapshot.root, &snapshot.catalog, visit)?;
            if tip != snapshot.tip {
                return Err(invalid("recovered WAL tip changed"));
            }
            Ok(snapshot.root.clone())
        })?;

        let takeover = Takeover {
            fs: fs.clone(),
            namespace,
            cache: &cache,
            lease,
            previous_lease,
            deadline,
        };
        let mut writer = takeover.claim(self, &old, version, snapshot)?;
        drop(staging);
        writer.sequence_floor = previous.sequence_limit;
        writer.segment_floor = previous.segment_limit;
        let journal = writer.bind_cache(
            fs,
            *uuid::Uuid::new_v4().as_bytes(),
            Some((&cache, takeover.lease)),
        )?;
        // Clear the transition proof before issuing a new acknowledgement.
        writer.renew(deadline)?;
        Ok((writer, journal, recovered))
    }
}
