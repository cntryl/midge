//! Only a confirmed replacement can retire its predecessor. The worker
//! forgets candidates on ambiguous evidence: leaking an unreachable object
//! is safe, deleting a possibly live generation is not.
use crate::selection::Reference;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;

use super::{
    Arc, Catalog, CloudStorage, Duration, Fingerprint, Identity, Instant, MidgeResult,
    ObjectMetadata, OperationDeadline, ResourceBudget, Writer,
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use parking_lot::Mutex;
use std::{collections::BTreeSet, sync::Weak};

mod objects;
mod sweep;
#[cfg(test)]
mod tests;

const IDLE_SLICE: Duration = Duration::from_millis(50);
/// Every publication replaces a root, and most replace a history page. Each
/// sweep checks its authority first, so let these small objects collect.
const CHAIN_BATCH: usize = 32;
const SWEEP_LIMIT: usize = 256;
/// A provider can refuse deletions for as long as its bucket policy is wrong.
/// Each attempt costs requests, so refused objects wait apart from new ones.
/// Only a few are tried at a time, after longer and longer waits, until one of
/// them is deleted.
const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
const PROBE_LIMIT: usize = 8;

/// Unpublished proofs are dropped together if the CAS is refused or uncertain.
pub(super) struct WalBatch {
    segments: Vec<Candidate>,
    pages: super::history::Pages,
}

pub(super) struct Cut {
    generation: u64,
    /// The holder reads this root or walks its history. Table views read
    /// neither, so they must not keep replaced roots and pages.
    history: bool,
    _charge: ResourceReservation,
}

/// The oldest generations that any live holder still needs.
#[derive(Clone, Copy)]
struct Oldest {
    all: u64,
    history: u64,
}

/// How a sweep tells the retired object from whatever now has its name.
enum Expected {
    /// The identity this writer observed.
    Observed(ObjectMetadata),
    /// Only the selection recorded it, as for an inherited object. The sweep
    /// observes it, so that no takeover waits for that request.
    Recorded(Reference),
}

#[derive(Clone)]
pub(super) enum Tier {
    Wal,
    History,
    Control,
    Root,
    Table(Identity, Weak<()>),
}

struct Candidate {
    previous: u64,
    tier: Tier,
    key: String,
    expected: Expected,
    digest: Fingerprint,
    verification: objects::Verification,
    /// An earlier attempt got no deletion.
    refused: bool,
    _charge: ResourceReservation,
}

impl Candidate {
    fn ready(&self, oldest: Oldest) -> bool {
        match &self.tier {
            Tier::Root | Tier::History => self.previous < oldest.history,
            Tier::Table(_, readers) => self.previous < oldest.all && readers.strong_count() == 0,
            Tier::Wal | Tier::Control => self.previous < oldest.all,
        }
    }

    fn is_chain(&self) -> bool {
        matches!(self.tier, Tier::Root | Tier::History)
    }
}

pub(super) struct Retirement {
    memory: ResourceBudget,
    windows: ResourceBudget,
    cuts: Mutex<Vec<Weak<Cut>>>,
    pending: Vec<Candidate>,
    /// Confirmed deletions whose catalog entries are still selected.
    deleted: BTreeSet<Identity>,
    /// History pages that the edit in progress wrote.
    staged: Vec<Reference>,
    /// Selected history pages that this writer uploaded.
    pages: Vec<(Reference, ObjectMetadata)>,
    sweep: Option<sweep::Sweep>,
    next_check: Option<Instant>,
    /// When a few refused objects may be tried again.
    not_before: Option<Instant>,
    /// Passes in a row that tried refused objects and deleted none of them.
    failed_passes: u32,
}

impl Retirement {
    pub(super) fn new(memory: &ResourceBudget) -> Self {
        Self {
            memory: memory.clone(),
            windows: objects::window_budget(memory),
            cuts: Mutex::default(),
            pending: Vec::new(),
            deleted: BTreeSet::new(),
            staged: Vec::new(),
            pages: Vec::new(),
            sweep: None,
            next_check: None,
            not_before: None,
            failed_passes: 0,
        }
    }

    pub(super) fn pin(&self, generation: u64, history: bool) -> MidgeResult<Arc<Cut>> {
        self.pin_in(&self.memory, generation, history)
    }

    pub(super) fn pin_in(
        &self,
        memory: &ResourceBudget,
        generation: u64,
        history: bool,
    ) -> MidgeResult<Arc<Cut>> {
        let charge = memory.reserve(
            size_of::<Cut>() + 4 * size_of::<usize>(),
            "cloud catalog pin",
        )?;
        let cut = Arc::new(Cut {
            generation,
            history,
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
        if let Some(proof) = self.prepare(previous, tier, key, metadata, digest) {
            self.pending.push(proof);
        }
    }

    pub(super) fn defer_wal(&mut self, previous: u64, batch: WalBatch) {
        self.pending.extend(batch.segments);
        self.defer_history(previous, batch.pages);
    }

    /// Retire the pages that the confirmed chain no longer names.
    pub(super) fn defer_history(&mut self, previous: u64, pages: super::history::Pages) {
        let mut known = std::mem::take(&mut self.pages);
        known.extend(pages.stored);
        for page in pages.previous {
            if !pages.chain.contains(&page) && !known.iter().any(|(own, _)| *own == page) {
                self.defer_recorded(
                    previous,
                    Tier::History,
                    crate::selection::history::history_path(page.id).0,
                    page,
                );
            }
        }
        let (selected, replaced) = known
            .into_iter()
            .partition(|(page, _)| pages.chain.contains(page));
        self.pages = selected;
        for (page, metadata) in replaced {
            self.defer(
                previous,
                Tier::History,
                crate::selection::history::history_path(page.id).0,
                metadata,
                page.digest,
            );
        }
    }

    /// Retire the files that `candidate` staged when it can never be selected.
    /// No reader ever saw them, so they need not outlive any generation.
    fn defer_unselected(&mut self, selected: &super::Root, candidate: &super::Root) {
        let (old, new) = (selected, candidate);
        for (old, new) in [(&old.manifest, &new.manifest), (&old.intents, &new.intents)] {
            if old == new {
                continue;
            }
            if let Ok(key) = crate::selection::catalog::metadata_path(new) {
                self.defer_recorded(0, Tier::Control, key.0, new.clone());
            }
        }
        let mut pages = std::mem::take(&mut self.staged);
        pages.extend(candidate.wal.clone().filter(|_| old.wal != new.wal));
        pages.dedup();
        for page in pages {
            let key = crate::selection::history::history_path(page.id);
            self.defer_recorded(0, Tier::History, key.0, page);
        }
    }

    pub(super) fn defer_root(&mut self, previous: u64, replaced: super::Selected) {
        self.defer(
            previous,
            Tier::Root,
            super::Selected::key(replaced.digest),
            ObjectMetadata {
                size: replaced.length,
                etag: replaced.etag,
                generation: replaced.generation,
            },
            replaced.digest,
        );
    }

    /// Queue an object that is known only by what the selection recorded.
    pub(super) fn defer_recorded(
        &mut self,
        previous: u64,
        tier: Tier,
        key: String,
        reference: Reference,
    ) {
        let digest = reference.digest;
        // Without a version, the object cannot be told from a replacement.
        if reference.version.is_some() {
            let expected = Expected::Recorded(reference);
            if let Ok(proof) = self.prepare_expected(previous, tier, key, expected, digest) {
                self.pending.push(proof);
            }
        }
    }

    /// Returns nothing when the object cannot be identified later, or when
    /// there is no memory for its record. The object then stays: cleanup must
    /// not fail the publication that made it obsolete.
    fn prepare(
        &self,
        previous: u64,
        tier: Tier,
        key: String,
        metadata: ObjectMetadata,
        digest: Fingerprint,
    ) -> Option<Candidate> {
        // Without a version, the object cannot be told from a replacement.
        metadata.generation.as_ref()?;
        let expected = Expected::Observed(metadata);
        self.prepare_expected(previous, tier, key, expected, digest)
            .ok()
    }

    fn prepare_expected(
        &self,
        previous: u64,
        tier: Tier,
        key: String,
        expected: Expected,
        digest: Fingerprint,
    ) -> MidgeResult<Candidate> {
        // Include the retained digest state and growth in both queues.
        let slots = if matches!(tier, Tier::Wal) { 4 } else { 2 };
        let identity = match &expected {
            Expected::Observed(metadata) => {
                metadata.etag.capacity()
                    + metadata
                        .generation
                        .as_ref()
                        .map_or(0, |version| version.id().len())
            }
            // The sweep replaces this with the observed identity.
            Expected::Recorded(reference) => {
                1024 + reference.version.as_ref().map_or(0, String::capacity)
            }
        };
        let bytes = slots * size_of::<Candidate>() + key.capacity() + identity;
        let charge = self.memory.reserve(bytes, "retired cloud object")?;
        Ok(Candidate {
            previous,
            tier,
            key,
            expected,
            digest,
            verification: objects::Verification::default(),
            refused: false,
            _charge: charge,
        })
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
        // A catalog edit can follow a finished sweep before the coordinator
        // next goes idle. Use the confirmed deletions in this publication.
        self.collect_sweep();
        self.deleted.retain(|id| catalog.retired(*id));
        catalog.prunable(&self.deleted, |id| {
            self.pending
                .iter()
                .any(|entry| matches!(&entry.tier, Tier::Table(table, _) if *table == id))
                || self.sweep.as_ref().is_some_and(|sweep| sweep.holds(id))
        })
    }

    pub(super) fn wake(&mut self) -> Option<Instant> {
        let fresh = self.sweep.is_some() || self.has_fresh_work();
        if !fresh && !self.pending.iter().any(|entry| entry.refused) {
            self.next_check = None;
            return None;
        }
        // Keep the same deadline while the mailbox is handling requests.
        let check = *self
            .next_check
            .get_or_insert_with(|| Instant::now() + IDLE_SLICE);
        let retry = self.not_before.filter(|_| !fresh);
        Some(retry.map_or(check, |retry| retry.max(check)))
    }

    /// Whether objects that were never refused are worth a pass.
    fn has_fresh_work(&self) -> bool {
        let fresh = || self.pending.iter().filter(|entry| !entry.refused);
        fresh().any(|entry| !entry.is_chain()) || fresh().count() >= CHAIN_BATCH
    }

    fn may_retry(&self) -> bool {
        self.not_before.is_none_or(|retry| retry <= Instant::now())
    }

    fn is_due(&self) -> bool {
        self.has_fresh_work()
            || (self.may_retry() && self.pending.iter().any(|entry| entry.refused))
    }

    fn oldest_cut(&mut self) -> Oldest {
        let mut oldest = Oldest {
            all: u64::MAX,
            history: u64::MAX,
        };
        for cut in self.cuts.get_mut().iter().filter_map(Weak::upgrade) {
            oldest.all = oldest.all.min(cut.generation);
            if cut.history {
                oldest.history = oldest.history.min(cut.generation);
            }
        }
        oldest
    }

    /// Take the objects that no reader, cache or current root can need.
    fn take_ready(&mut self, limit: u64) -> Vec<Candidate> {
        let oldest = self.oldest_cut();
        let oldest = Oldest {
            all: oldest.all.min(limit),
            history: oldest.history.min(limit),
        };
        let mut probes = if self.may_retry() { PROBE_LIMIT } else { 0 };
        // This keeps the order of the rest, and refused objects return at the
        // end, so every one of them gets its turn.
        let ready = self
            .pending
            .extract_if(.., |entry| {
                let take = entry.ready(oldest) && (!entry.refused || probes > 0);
                probes -= usize::from(take && entry.refused);
                take
            })
            .take(SWEEP_LIMIT)
            .collect();
        if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit();
        }
        ready
    }

    fn retry_delay(&self) -> Duration {
        let doublings = self.failed_passes.saturating_sub(1).min(16);
        (RETRY_DELAY * (1 << doublings)).min(MAX_RETRY_DELAY)
    }

    fn collect_sweep(&mut self) {
        let Some(sweep) = self.sweep.take_if(|sweep| sweep.is_finished()) else {
            return;
        };
        let outcome = sweep.finish();
        let probed = outcome.recovered || outcome.retry.iter().any(|entry| entry.refused);
        self.deleted.extend(outcome.deleted);
        if outcome.recovered {
            self.failed_passes = 0;
            self.not_before = None;
            for entry in &mut self.pending {
                entry.refused = false;
            }
        }
        let first = self.not_before.is_none() && !outcome.retry.is_empty();
        let failed = first || (probed && !outcome.recovered);
        if failed {
            self.failed_passes = self.failed_passes.saturating_add(1);
            self.not_before = Some(Instant::now() + self.retry_delay());
        }
        // 1, 2, 4, 8 and so on: a refusal that never clears stays visible.
        let visible = failed && self.failed_passes.is_power_of_two();
        if let (true, Some(error)) = (visible, &outcome.error) {
            ::tracing::warn!(
                %error,
                passes = self.failed_passes,
                objects = outcome.retry.len() + self.pending.len(),
                "replaced cloud objects cannot be deleted and stay in the bucket"
            );
        }
        for mut entry in outcome.retry {
            entry.refused = true;
            self.pending.push(entry);
        }
        if !self.pending.iter().any(|entry| entry.refused) {
            self.failed_passes = 0;
            self.not_before = None;
        }
    }
}

impl Writer {
    /// Clean up after a refused edit. `apply` fences this writer before it
    /// submits a control change, so without that nothing can select the files.
    pub(super) fn settle_candidate<T>(
        &mut self,
        candidate: &super::Root,
        result: MidgeResult<T>,
    ) -> MidgeResult<T> {
        if result.is_err() && !self.fenced {
            self.retirement.defer_unselected(&self.selected, candidate);
        }
        self.retirement.staged.clear();
        let storage = self.cache.as_ref().and_then(|cache| cache.storage.get());
        if let Some(storage) = storage.filter(|_| result.is_ok()) {
            storage.drop_spares(self.selected.retired);
        }
        result
    }

    /// Queue what a confirmed takeover replaced in the same control change.
    /// This makes no request: cleanup must never fail or delay a takeover.
    pub(super) fn retire_replaced(
        &mut self,
        previous: &super::Root,
        replaced: super::Selected,
        pages: Option<super::history::Pages>,
    ) {
        let generation = previous.generation;
        self.retirement.defer_root(generation, replaced);
        let selected = [self.selected.manifest.id, self.selected.intents.id];
        for reference in [&previous.manifest, &previous.intents] {
            if selected.contains(&reference.id) {
                continue;
            }
            if let Ok(key) = crate::selection::catalog::metadata_path(reference) {
                self.retirement
                    .defer_recorded(generation, Tier::Control, key.0, reference.clone());
            }
        }
        if let Some(pages) = pages {
            self.retirement.defer_history(generation, pages);
        }
    }

    pub(super) fn stage_wal_retirement(
        &mut self,
        candidate: &mut super::Root,
        catalog: &Catalog,
        deadline: &OperationDeadline,
        checked: Option<&super::history::CheckedWal>,
    ) -> MidgeResult<Option<WalBatch>> {
        let store = self.store.clone();
        let mut covered = Vec::new();
        let mut staged = Vec::new();
        let pages = self.while_renewing(|| {
            let io = store.io(deadline).wal;
            let mut prepare = |prefix, metadata: &ObjectMetadata| {
                covered.push((prefix, metadata.clone()));
                Ok(())
            };
            match checked {
                Some(proof) => proof.retire(&io, candidate, catalog, &mut staged, &mut prepare),
                None => super::history::retire(&io, candidate, catalog, &mut staged, &mut prepare),
            }
        });
        self.retirement.staged = staged;
        let pages = pages?;
        // This includes segments from a predecessor. Its readers are fenced,
        // and fail on a missing object.
        let mut batch = Vec::new();
        for (prefix, metadata) in covered {
            if let Some(proof) = self.retirement.prepare(
                self.selected.generation,
                Tier::Wal,
                super::history::key(prefix),
                metadata,
                prefix.digest,
            ) {
                batch.push(proof);
            }
        }
        Ok(pages.map(|pages| WalBatch {
            segments: batch,
            pages,
        }))
    }

    /// Give reclamation a scheduled turn between control commands. Provider
    /// checks and deletions run separately from commits and renewals.
    pub(super) fn reclaim_due(&mut self, deadline: &OperationDeadline) {
        // Poll or retry with a new interval after this turn, including while
        // a sweep is in flight or all pending objects are pinned.
        self.retirement.next_check = None;
        self.retirement.collect_sweep();
        if self.retirement.sweep.is_none() && self.retirement.is_due() {
            self.start_sweep(deadline);
        }
    }

    #[cfg(test)]
    pub(super) fn reclaims(&self) -> bool {
        self.retirement.sweep.is_some()
    }

    pub(super) fn reclaim_before_close(&mut self, deadline: &OperationDeadline) {
        while deadline.remaining() >= IDLE_SLICE {
            self.retirement.collect_sweep();
            // This runs on the thread that renews the lease, and a long queue
            // can outlast it. A pass lasts no longer than the lease it starts
            // with, so renew first.
            if self.renew_if_due(DEFAULT_STORAGE_IO_TIMEOUT).is_err() {
                return;
            }
            if self.retirement.sweep.is_none() && !self.start_sweep(deadline) {
                return;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn start_sweep(&mut self, deadline: &OperationDeadline) -> bool {
        // A private restart validates the entire ancestor catalog, including
        // its table inventory and WAL. Advance the private pin durably before
        // freeing any of it, using the normal journal deadline. A live
        // inspection still compares that private pin, so wait for it to end.
        let oldest = self.retirement.oldest_cut();
        let may_retry = self.retirement.may_retry();
        if self.current.recovering_cache.is_some()
            || Arc::strong_count(&self.inspections) > 1
            || !self
                .retirement
                .pending
                .iter()
                .any(|entry| entry.ready(oldest) && (may_retry || !entry.refused))
        {
            return false;
        }
        if self.cache_generation < self.selected.generation && self.refresh_cache(deadline).is_err()
        {
            return false;
        }
        let limit = self.cache_generation.min(self.selected.generation);
        let mut ready = self.retirement.take_ready(limit);
        ready.retain(|candidate| match &candidate.tier {
            Tier::Table(id, _) => self.catalog.retired_table(*id).is_some_and(|proof| {
                proof.id().remote_key() == candidate.key && proof.digest() == candidate.digest
            }),
            _ => true,
        });
        if ready.is_empty() || self.check().is_err() {
            self.retirement.pending.extend(ready);
            return false;
        }
        let left = self.valid_until.saturating_duration_since(Instant::now());
        self.retirement.sweep = sweep::Sweep::start(
            self.store.clone(),
            self.current.clone(),
            self.selected.generation,
            ready,
            self.retirement.windows.clone(),
            deadline.earlier(OperationDeadline::from_budget(left)),
        );
        self.retirement.sweep.is_some()
    }
}
