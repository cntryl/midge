//! Only a confirmed replacement can retire its predecessor. The worker
//! forgets candidates on ambiguous evidence: leaking an unreachable object
//! is safe, deleting a possibly live generation is not.
use super::{
    Arc, Catalog, CloudStorage, Duration, Fingerprint, Identity, Instant, MidgeResult,
    ObjectMetadata, OperationDeadline, ResourceBudget, Writer,
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use parking_lot::Mutex;
use std::{collections::BTreeSet, sync::Weak};

mod objects;

const IDLE_SLICE: Duration = Duration::from_millis(50);

/// Unpublished proofs are dropped together if the CAS is refused or uncertain.
pub(super) struct WalBatch(Vec<Candidate>);

pub(super) struct Cut {
    generation: u64,
    _charge: ResourceReservation,
}

pub(super) enum Tier {
    Wal,
    Control,
    Table(Identity, Weak<()>),
}

struct Candidate {
    previous: u64,
    tier: Tier,
    key: String,
    metadata: ObjectMetadata,
    digest: Fingerprint,
    _charge: ResourceReservation,
}

impl Candidate {
    fn ready(&self, oldest: u64) -> bool {
        self.previous < oldest
            && match &self.tier {
                Tier::Table(_, readers) => readers.strong_count() == 0,
                _ => true,
            }
    }
}

pub(super) struct Retirement {
    memory: ResourceBudget,
    cuts: Mutex<Vec<Weak<Cut>>>,
    pending: Vec<Candidate>,
    /// Confirmed deletions whose catalog entries are still selected.
    deleted: BTreeSet<Identity>,
}

impl Retirement {
    pub(super) fn new(memory: &ResourceBudget) -> Self {
        Self {
            memory: memory.clone(),
            cuts: Mutex::default(),
            pending: Vec::new(),
            deleted: BTreeSet::new(),
        }
    }

    pub(super) fn pin(&self, generation: u64) -> MidgeResult<Arc<Cut>> {
        let charge = self.memory.reserve(
            size_of::<Cut>() + 4 * size_of::<usize>(),
            "cloud catalog pin",
        )?;
        let cut = Arc::new(Cut {
            generation,
            _charge: charge,
        });
        let mut cuts = self.cuts.lock();
        cuts.retain(|pin| pin.strong_count() > 0);
        cuts.push(Arc::downgrade(&cut));
        Ok(cut)
    }

    pub(super) fn defer(
        &mut self,
        previous: u64,
        tier: Tier,
        key: String,
        metadata: ObjectMetadata,
        digest: Fingerprint,
    ) {
        if let Ok(Some(proof)) = self.prepare(previous, tier, key, metadata, digest) {
            self.pending.push(proof);
        }
    }

    pub(super) fn defer_wal(&mut self, batch: WalBatch) {
        self.pending.extend(batch.0);
    }

    fn prepare(
        &self,
        previous: u64,
        tier: Tier,
        key: String,
        metadata: ObjectMetadata,
        digest: Fingerprint,
    ) -> MidgeResult<Option<Candidate>> {
        // Avoid holding proof memory and reading an entire retired object
        // from a provider that cannot enforce the generation on delete.
        if !metadata.supports_generation_delete() {
            return Ok(None);
        }
        // Include growth in the staging vector and the eventual idle queue.
        let slots = if matches!(tier, Tier::Wal) { 4 } else { 2 };
        let bytes = slots * size_of::<Candidate>()
            + key.capacity()
            + metadata.etag.capacity()
            + metadata
                .generation
                .as_ref()
                .map_or(0, |version| version.id().len());
        let charge = self.memory.reserve(bytes, "retired cloud object")?;
        Ok(Some(Candidate {
            previous,
            tier,
            key,
            metadata,
            digest,
            _charge: charge,
        }))
    }

    pub(super) fn defer_tables(
        &mut self,
        previous: u64,
        catalog: &mut Catalog,
        cloud: &Arc<CloudStorage>,
    ) {
        for table in catalog.retired_tables_mut() {
            if let Some((readers, metadata)) = table.take_retirement(cloud) {
                self.defer(
                    previous,
                    Tier::Table(table.id().table, readers),
                    table.id().remote_key(),
                    metadata,
                    table.digest(),
                );
            }
        }
    }

    pub(super) fn prunable(&mut self, catalog: &Catalog) -> Vec<Identity> {
        self.deleted.retain(|id| catalog.retired(*id));
        catalog.prunable(&self.deleted, |id| {
            self.pending
                .iter()
                .any(|entry| matches!(&entry.tier, Tier::Table(table, _) if *table == id))
        })
    }

    pub(super) fn wake(&self) -> Option<Instant> {
        (!self.pending.is_empty()).then(|| Instant::now() + IDLE_SLICE)
    }

    fn ready_index(&mut self) -> Option<usize> {
        let oldest = self
            .cuts
            .get_mut()
            .iter()
            .filter_map(Weak::upgrade)
            .map(|cut| cut.generation)
            .min()
            .unwrap_or(u64::MAX);
        self.pending.iter().position(|entry| entry.ready(oldest))
    }

    fn next(&mut self) -> Option<Candidate> {
        let index = self.ready_index()?;
        let ready = self.pending.swap_remove(index);
        if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit();
        }
        Some(ready)
    }
}

impl Writer {
    pub(super) fn stage_wal_retirement(
        &mut self,
        candidate: &mut super::Root,
        catalog: &Catalog,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<WalBatch>> {
        let store = self.store.clone();
        let mut covered = Vec::new();
        let advanced = self.while_renewing(|| {
            let io = store.io(deadline).wal;
            super::history::retire(&io, candidate, catalog, |prefix, metadata| {
                covered.push((prefix, metadata.clone()));
                Ok(())
            })
        })?;
        let mut batch = Vec::new();
        for (prefix, metadata) in covered {
            // A predecessor may still have readers for its own segments.
            if prefix.segment > self.segment_floor {
                if let Some(proof) = self.retirement.prepare(
                    self.selected.generation,
                    Tier::Wal,
                    super::history::key(prefix),
                    metadata,
                    prefix.digest,
                )? {
                    batch.push(proof);
                }
            }
        }
        Ok(advanced.then_some(WalBatch(batch)))
    }

    fn retirement_authority(
        &self,
        io: &super::BlockingCloud<'_>,
    ) -> MidgeResult<(super::Control, ObjectMetadata)> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::inject_metadata_retention_authority_read_failure",
            |_| Err(super::MidgeError::Timeout(
                "cloud retirement authority read".into()
            ))
        );
        self.store.load(io)
    }

    /// Work only on an idle turn. A pending WAL and lease renewal have
    /// priority over reclamation. An unconfirmed generation stays intact.
    pub(super) fn reclaim_idle(&mut self, deadline: &OperationDeadline) {
        self.reclaim(deadline, IDLE_SLICE);
    }

    pub(super) fn reclaim_before_close(&mut self, deadline: &OperationDeadline) {
        if deadline.remaining() >= IDLE_SLICE {
            self.reclaim(deadline, deadline.remaining());
        }
    }

    fn reclaim(&mut self, deadline: &OperationDeadline, slice: Duration) {
        // A private restart validates the entire ancestor catalog, including
        // its table inventory and WAL. Advance the private pin durably before
        // freeing any of it, using the normal journal deadline. A live
        // inspection still compares that private pin, so wait for it to end.
        if self.current.recovering_cache.is_some()
            || Arc::strong_count(&self.inspections) > 1
            || self.retirement.ready_index().is_none()
        {
            return;
        }
        if self.cache_generation < self.selected.generation && self.refresh_cache(deadline).is_err()
        {
            return;
        }
        let deadline = deadline.earlier(OperationDeadline::from_budget(slice));
        if self.check_staging(&deadline).is_err() {
            return;
        }
        let io = self.store.io(&deadline);
        let Ok((control, version)) = self.retirement_authority(&io.control) else {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::cloud::metadata_retention_authority_read_failed"
            );
            return;
        };
        if control != self.current
            || version != self.version
            || !control
                .selected
                .read(&io.control, self.selected.database)
                .is_ok_and(|root| root == self.selected)
        {
            return;
        }
        while !deadline.is_expired() && self.check().is_ok() {
            let Some(candidate) = self.retirement.next() else {
                break;
            };
            if candidate.previous >= self.cache_generation
                || candidate.previous >= self.selected.generation
            {
                return;
            }
            let provider = match candidate.tier {
                Tier::Control => &io.control,
                Tier::Wal => &io.wal,
                Tier::Table(id, _) => {
                    if !self.catalog.retired_table(id).is_some_and(|proof| {
                        proof.id().remote_key() == candidate.key
                            && proof.digest() == candidate.digest
                    }) {
                        return;
                    }
                    &io.sst
                }
            };
            let result = objects::verify_and_delete(
                provider,
                &candidate.key,
                &candidate.metadata,
                candidate.digest,
                &self.store.edit_memory,
            );
            if let (Ok(()), Tier::Table(id, _)) = (&result, &candidate.tier) {
                self.retirement.deleted.insert(*id);
            }
            if result.is_err() && deadline.is_expired() {
                // The next turn must still recheck the original generation.
                self.retirement.pending.push(candidate);
                break;
            }
        }
    }
}
