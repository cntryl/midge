//! A private cache may extend its own WAL under a remote reservation. It
//! cannot change the shared catalog, reserve new IDs or retire remote data.
use super::{
    create, initial_prefix, Fs, FsLeaderStore, Identity, Journal, LeaderStore, LocalClaim,
    MidgeError, MidgeResult, Namespace, Root, Selector, Transaction, TxnBatchRecord,
    DEFAULT_STORAGE_IO_TIMEOUT,
};
use crate::lease::{Admission, LeaseClock};
use crate::selection::cache_authority::{CacheAuthority, CacheGrant};
use crate::selection::{catalog::Encoded, wal::Link, Catalog, Prefix};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use std::sync::{Arc, Weak};

mod disk;
pub struct CacheJournal {
    disk: Option<disk::PrivateWal>,
    pub(super) journal: Journal,
    family_charge: ResourceReservation,
    pub(super) authority: Weak<CacheAuthority>,
    pub(super) sealed_tip: Option<Link>,
}

impl Drop for CacheJournal {
    fn drop(&mut self) {
        // A live handle can still append. An interrupted or populated active
        // file cannot prove a drain even if its last sync succeeded.
        if self.journal.ready().is_ok() && self.journal.log.is_empty() {
            if let Some(authority) = self.authority.upgrade() {
                authority.close(self.sealed_tip);
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::selection) struct CacheReservation<'a> {
    pub remote: &'a Root,
    pub catalog: &'a Catalog,
    pub memory: &'a ResourceBudget,
    pub previous: Option<Link>,
    pub segment_floor: u64,
    pub sequence_floor: u64,
}

pub(in crate::selection) enum CacheClaim<'a> {
    Fresh(LocalClaim),
    Resume(&'a Root, Arc<FsLeaderStore>, Namespace),
}

pub(in crate::selection) struct PreparedCache {
    initial: Root,
    families: Catalog,
    bodies: Encoded,
    family_charge: ResourceReservation,
    previous: Option<Link>,
    sequence_floor: u64,
}

impl CacheJournal {
    /// Rebase to the confirmed remote cut without selecting any buffered
    /// bytes. The next append and the outstanding sync ticket still refer
    /// to the same active file. Retire sealed files only after local selection.
    pub(super) fn extend(&mut self, grant: &CacheGrant) -> MidgeResult<()> {
        let mut retiring = Vec::new();
        let tracked = self.disk.is_some();
        self.write(std::iter::empty(), |journal| {
            journal.ready()?;
            let current = &journal.selector.selected;
            if current.database != grant.database
                || current.owner != grant.owner
                || current.epoch != grant.epoch
                || current.remote_ancestor.is_none()
                || current.sequence_limit > grant.sequence_limit
                || current.segment_limit > grant.segment_limit
            {
                return Err(MidgeError::Fenced("stale cache reservation".into()));
            }
            if current.remote_ancestor == Some(grant.ancestor) {
                if current.sequence_limit != grant.sequence_limit
                    || current.segment_limit != grant.segment_limit
                    || crate::selection::history::anchor(current) != grant.tip
                {
                    return Err(super::invalid("inconsistent cache grant"));
                }
                return Ok(());
            }
            let fs = journal.selector.fs.as_ref();
            let mut next = super::successor(current, *uuid::Uuid::new_v4().as_bytes())?;
            next.sequence_limit = grant.sequence_limit;
            next.segment_limit = grant.segment_limit;
            if let Some(shared) = crate::selection::history::shared_prefix(fs, current, grant.tip)?
            {
                if tracked {
                    crate::selection::history::visit_prefixes(fs, current, |prefix, _| {
                        if grant.tip.is_some_and(|tip| prefix.segment <= tip.segment)
                            && Some(prefix) != current.active
                        {
                            retiring.push(prefix);
                        }
                        Ok(())
                    })?;
                }
                journal.stage_checkpoint(shared, &mut next)?;
            }
            let selector = &mut journal.selector;
            // Ordinary local transitions cannot change the remote ancestor.
            // Check all other invariants before binding the proven new one.
            next.validate_after(&selector.selected)?;
            next.remote_ancestor = Some(grant.ancestor);
            selector.fenced = true;
            super::super::replace(
                &selector.fs,
                &selector.lease,
                selector.namespace,
                Some(&selector.selected),
                &next,
                &selector.syncs,
                Admission::Join,
            )?;
            selector.selected = next;
            selector.fenced = false;
            journal.log.extend_limit(&selector.selected);
            Ok(())
        })?;
        if let Some(disk) = &mut self.disk {
            disk.defer(retiring);
        }
        Ok(())
    }
}

impl CacheReservation<'_> {
    // Check the range and charge the private catalog before claiming the
    // directory or publishing the replacement grant.
    pub(in crate::selection) fn prepare(
        self,
        attempt: Identity,
        predecessor: Option<&Root>,
    ) -> MidgeResult<PreparedCache> {
        let Self {
            remote,
            catalog,
            memory,
            previous,
            segment_floor,
            sequence_floor,
        } = self;
        let segment = previous
            .map_or(0, |link| link.segment)
            .max(segment_floor)
            .checked_add(1)
            .filter(|id| *id <= remote.segment_limit)
            .ok_or_else(|| MidgeError::Busy("reserve a private segment first".into()))?;
        let mut initial = Root {
            generation: 1,
            predecessor: [0; 32],
            publication: attempt,
            remote_ancestor: Some(remote.identity()?),
            wal: None,
            retired: previous.map_or(0, |link| link.segment),
            anchor: previous.map_or([0; 32], |link| link.digest),
            anchor_sequence: previous.map_or(0, |link| link.last_sequence),
            ..remote.clone()
        };
        if let Some(old) = predecessor {
            let active = old
                .active
                .ok_or_else(|| super::invalid("missing cache WAL"))?;
            if old.database != initial.database
                || old.remote_ancestor.is_none()
                || old.epoch >= initial.epoch
                || old.sequence_limit > sequence_floor
                || old.segment_limit >= segment
                || initial.retired != active.segment
                || initial.anchor != active.digest
            {
                return Err(super::invalid("unproven cache replacement"));
            }
            initial.generation = old
                .generation
                .checked_add(1)
                .ok_or_else(|| super::invalid("cache generation exhausted"))?;
            initial.predecessor = old.identity()?;
        }
        initial.active = Some(initial_prefix(&initial, segment, previous)?);
        let (mut families, family_charge) = catalog.cache_families(attempt, memory)?;
        let bodies = families.prepare(catalog, &mut initial)?;
        Ok(PreparedCache {
            initial,
            families,
            bodies,
            family_charge,
            previous,
            sequence_floor,
        })
    }
}

impl CacheJournal {
    pub(in crate::selection) fn create(
        fs: Arc<dyn Fs>,
        prepared: PreparedCache,
        authority: Weak<CacheAuthority>,
        claim: CacheClaim<'_>,
    ) -> MidgeResult<Self> {
        let PreparedCache {
            initial,
            families,
            bodies,
            family_charge,
            previous,
            sequence_floor,
        } = prepared;
        let ((log, sync_file), selector) = match claim {
            CacheClaim::Resume(old, lease, namespace) => {
                let log = create(fs.as_ref(), &lease, &initial, &bodies, Some(old))?;
                // Ordinary local successors cannot change their remote ancestor.
                // Here the new remote grant already selects the entire old WAL.
                let syncs = crate::wal::syncs::PublicationSyncs::default();
                super::super::replace(
                    &fs,
                    &lease,
                    namespace,
                    Some(old),
                    &initial,
                    &syncs,
                    Admission::Join,
                )?;
                let history = crate::selection::history::Retained::read(fs.as_ref(), &initial)?;
                (
                    log,
                    Selector {
                        private_history: None,
                        history,
                        fs,
                        lease,
                        syncs,
                        namespace,
                        selected: initial,
                        replaced: None,
                        fenced: false,
                    },
                )
            }
            CacheClaim::Fresh(claim) => {
                let lease = Arc::new(FsLeaderStore::with_timeout(
                    fs.clone(),
                    LeaseClock::default(),
                    DEFAULT_STORAGE_IO_TIMEOUT,
                ));
                let local = lease
                    .acquire_leadership_with_minimum_epoch(
                        &hex::encode(initial.owner),
                        initial.epoch - 1,
                    )
                    .map_err(|e| e.into_writer_effect_error("cache lease acquisition"))?;
                if local.epoch != initial.epoch {
                    return Err(MidgeError::Fenced(
                        "cache epoch differs from control".into(),
                    ));
                }
                let log = create(fs.as_ref(), &lease, &initial, &bodies, None)?;
                (log, Selector::initialize(fs, lease, claim, initial)?)
            }
        };
        Ok(Self {
            authority,
            family_charge,
            disk: None,
            sealed_tip: previous,
            journal: Journal {
                edit_memory: super::ResourceBudget::new(crate::selection::CONTROL_LIMIT),
                recovered_intents: 0,
                prunable: Vec::new(),
                counters: super::CounterSink::default(),
                catalog: families,
                selector,
                log,
                sync_file: Some(sync_file),
                sequence_floor,
                selected_through: sequence_floor,
                frame: Vec::new(),
            },
        })
    }

    pub(in crate::selection) fn bound_to(&self, cache: &Arc<CacheAuthority>) -> bool {
        self.authority.ptr_eq(&Arc::downgrade(cache))
    }

    fn check(&self) -> MidgeResult<()> {
        self.authority
            .upgrade()
            .ok_or_else(|| MidgeError::Fenced("cloud writer closed".into()))?
            .check()
    }

    fn check_completion(&self) -> MidgeResult<()> {
        self.check().map_err(|e| {
            MidgeError::OutcomeUnknown(format!("cloud ownership changed during private write: {e}"))
        })
    }

    pub(super) fn write<T>(
        &mut self,
        writes: impl Iterator<Item = (u32, u64)>,
        operation: impl FnOnce(&mut Journal) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let authority = self
            .authority
            .upgrade()
            .ok_or_else(|| MidgeError::Fenced("cloud writer closed".into()))?;
        let mut progress = authority.admit(writes)?;
        // The private ROOT records the WAL and the catalog at cache creation.
        // Live admission and replay follow subsequent shared family edits.
        if let Some((families, charge)) = progress.pending_families.take() {
            self.journal.catalog = families;
            self.family_charge = charge;
        }
        let result = operation(&mut self.journal);
        progress.buffered_from = match (self.journal.ready(), self.journal.log.prefix()) {
            (Ok(()), Ok(prefix)) if Some(prefix) == self.journal.selector.selected.active => None,
            (Ok(()), Ok(_)) => Some(progress.buffered_from.unwrap_or(0)),
            // An uncertain suffix cannot authorize any overlapping publication.
            _ => Some(0),
        };
        let result = result?;
        self.check_completion()?;
        Ok(result)
    }

    /// Append a transaction under the reserved remote range.
    ///
    /// # Errors
    /// Refuses invalid transactions, revoked ownership or interrupted writes.
    pub fn append<C: AsRef<[TxnBatchRecord]>>(
        &mut self,
        txn: Transaction,
        chunks: impl IntoIterator<Item = MidgeResult<C>>,
    ) -> MidgeResult<()> {
        self.write(std::iter::once((txn.family, txn.begin)), |journal| {
            journal.append(txn, chunks)
        })
    }

    /// Select the exact locally durable prefix.
    ///
    /// # Errors
    /// Withholds success on an incomplete barrier.
    pub fn sync_group(&mut self, publication: Identity) -> MidgeResult<&Root> {
        self.write(std::iter::empty(), |journal| {
            journal.sync_group(publication).map(drop)
        })?;
        Ok(&self.journal.selector.selected)
    }

    /// Select the sealed segment and start a new one under the same reservation.
    ///
    /// # Errors
    /// Refuses exhausted reservations, failed barriers and stale ownership.
    pub fn rotate(&mut self, publication: Identity) -> MidgeResult<Prefix> {
        if let Some(disk) = &self.disk {
            let bytes = crate::wal::frame::encoded_frame_len(crate::selection::wal::HEADER)?;
            disk.budget.admit_wal_control_bytes(bytes as u64)?;
        }
        let (prefix, tip) = self.write(std::iter::empty(), |journal| {
            let previous = journal.log.prefix()?;
            let tip = Link {
                segment: previous.segment,
                digest: previous.digest,
                last_sequence: journal.log.last_sequence(),
            };
            journal.rotate(publication)?;
            Ok((previous, tip))
        })?;
        self.sealed_tip = Some(tip);
        Ok(prefix)
    }

    /// Inspect the selected prefix without changing the local or remote store.
    ///
    /// # Errors
    /// Fails if the cache has lost authority.
    pub fn selected(&self) -> MidgeResult<&Root> {
        self.check()?;
        self.journal.ready()?;
        Ok(&self.journal.selector.selected)
    }
}
