//! Changes to family frontiers and table membership are single control edits.
//!
//! A `CacheOwner` selects a flush or compaction in one edit. Earlier versions
//! selected an intent first and settled it in a second edit. `prepare_flush`,
//! `prepare_compaction` and `commit_intent` still do that, so that tests can
//! recover a database that such a version left between the two.
use super::{history, Catalog, Identity, MidgeResult, OperationDeadline, Writer};
use crate::selection::table::{FrozenFlush, VerifiedTable};

impl Writer {
    /// Bind a flush of the caller's complete frozen family through this cut.
    ///
    /// # Errors
    /// Returns busy until overlapping private transactions have been uploaded.
    /// Rejects missing rows, split transactions, stale selections and failed I/O.
    pub fn prepare_flush(
        &mut self,
        id: Identity,
        flush: FrozenFlush<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.prepare_flush_parts(id, vec![flush], deadline)
    }

    // Splitting a large transaction into physical tables must never split
    // its durability proof. Check the whole WAL against one ordered set and
    // publish all destinations in one intent with one family frontier.
    pub(super) fn prepare_flush_parts(
        &mut self,
        id: Identity,
        parts: Vec<FrozenFlush<'_>>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        let first = parts.first().ok_or_else(|| super::invalid("empty flush"))?;
        let family = first.id().family;
        let through = first.through();
        if parts
            .iter()
            .any(|part| part.id().family != family || part.through() != through)
            || parts
                .windows(2)
                .any(|pair| pair[0].max_sequence() >= pair[1].max_sequence())
        {
            return Err(super::invalid("inconsistent flush partitions"));
        }
        // Rows retain their original WAL sequence across a repeated key,
        // a tombstone and a later write to that same key.
        let (store, root, catalog) = (
            self.store.clone(),
            self.selected.clone(),
            self.catalog.clone(),
        );
        let covered = |txn, row: &crate::wal::encoding::TxnBatchRecord| {
            let slot = parts.partition_point(|part| part.max_sequence() < row.seq);
            parts[slot.min(parts.len() - 1)].check(&catalog, txn, row)
        };
        self.while_renewing(|| {
            let io = store.io(deadline);
            history::walk(&io.wal, &root, &catalog, |txn, row| covered(txn, &row))
        })?;
        let cache = self.cache.clone();
        let pin = cache
            .as_ref()
            .map(|cache| self.pin_private_family(cache, family, through, deadline, covered))
            .transpose()?;
        self.edit_catalog(id, deadline, |catalog| {
            let mut outputs = Vec::with_capacity(parts.len());
            for mut part in parts {
                part.verify_destination(&store.stores.sst, deadline, &store.edit_memory)?;
                outputs.push(part.into_verified()?);
            }
            catalog.stage(id, vec![], 0, Some(through), outputs)
        })?;
        if let Some(pin) = pin {
            pin.commit();
        }
        Ok(())
    }

    /// # Errors
    /// Refuses absent or claimed inputs, invalid output identities and stale writers.
    pub fn prepare_compaction(
        &mut self,
        id: Identity,
        inputs: Vec<Identity>,
        level: u32,
        mut outputs: Vec<VerifiedTable>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let store = self.store.clone();
        self.edit_catalog(id, deadline, |catalog| {
            for output in &mut outputs {
                output.verify_destination(&store.stores.sst, deadline, &store.edit_memory)?;
            }
            catalog.stage(id, inputs, level, None, outputs)
        })
    }

    /// # Errors
    /// Refuses a stale intent or a changed remote table. On success the same
    /// selection both installs the outputs and removes the intent.
    pub fn commit_intent(
        &mut self,
        id: Identity,
        publication: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.edit_catalog(publication, deadline, |catalog| catalog.settle(id))
    }

    /// Advance the covered anchor. No remote object is deleted here.
    ///
    /// # Errors
    /// Requires the exact selected metadata and verified WAL coverage.
    pub fn retire_covered(
        &mut self,
        publication: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<u64> {
        let mut candidate = self.proposal(publication)?;
        let store = self.store.clone();
        let io = store.io(deadline);
        let catalog = Catalog::read_cloud(&io.control, &io.sst, &self.selected)?;
        self.check_staging(deadline)?;
        if let Some(wal) = self.stage_wal_retirement(&mut candidate, &catalog, deadline, None)? {
            let previous_generation = self.selected.generation;
            self.publish_verified(candidate, deadline)?;
            self.retirement.defer_wal(previous_generation, wal);
        }
        Ok(self.selected.retired)
    }

    // Only this writer's pins hold a replaced catalog. A predecessor that is
    // still copying one is fenced, and fails when it is gone.
    pub(super) fn defer_owned_catalog(
        &mut self,
        generation: u64,
        previous: [crate::selection::Reference; 2],
        versions: [super::ObjectMetadata; 2],
    ) {
        // Nothing is recorded for the catalog this writer inherited.
        let owned = self.owned_catalog.replace(versions);
        for (slot, reference) in previous.into_iter().enumerate() {
            let Ok(key) = crate::selection::catalog::metadata_path(&reference) else {
                continue;
            };
            if reference.id == self.selected.manifest.id || reference.id == self.selected.intents.id
            {
                continue;
            }
            let tier = super::retirement::Tier::Control;
            let Some(identity) = owned.as_ref().map(|owned| &owned[slot]) else {
                self.retirement
                    .defer_recorded(generation, tier, key.0, reference);
                continue;
            };
            if reference.length == identity.size
                && crate::selection::objects::version(identity).ok() == reference.version
            {
                self.retirement
                    .defer(generation, tier, key.0, identity.clone(), reference.digest);
            }
        }
    }
}
