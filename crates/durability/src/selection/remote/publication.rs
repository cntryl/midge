//! Changes to family frontiers and table membership are single control edits.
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
        let covered = |txn, row: &crate::wal::encoding::TxnBatchRecord| {
            let slot = parts.partition_point(|part| part.max_sequence() < row.seq);
            parts[slot.min(parts.len() - 1)].check(&self.catalog, txn, row)
        };
        let io = self.store.io(deadline);
        history::walk(&io.wal, &self.selected, &self.catalog, |txn, row| {
            covered(txn, &row)
        })?;
        let cache = self.cache.clone();
        let pin = cache
            .as_ref()
            .map(|cache| self.pin_private_family(cache, family, through, deadline, covered))
            .transpose()?;
        let store = self.store.clone();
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
        let io = self.store.io(deadline);
        let catalog = Catalog::read_cloud(&io.control, &io.sst, &self.selected)?;
        self.check_staging(deadline)?;
        if let Some(wal) = history::retire(&io.wal, &mut candidate, &catalog, self.segment_floor)? {
            let generation = self.selected.generation;
            self.publish_verified(candidate, deadline)?;
            self.defer_owned_wal(generation, wal);
        }
        Ok(self.selected.retired)
    }

    pub(super) fn defer_owned_wal(
        &mut self,
        generation: u64,
        retired: Vec<(crate::selection::Prefix, super::ObjectMetadata)>,
    ) {
        for (prefix, identity) in retired {
            self.retirement.defer(
                generation,
                super::retirement::Tier::Wal,
                history::key(prefix),
                identity,
                prefix.digest,
            );
        }
    }

    // Only this writer knows every outstanding pin on its own output. A
    // predecessor may still be copying the manifest we inherited from it.
    pub(super) fn defer_owned_catalog(
        &mut self,
        generation: u64,
        previous: [crate::selection::Reference; 2],
        versions: [super::ObjectMetadata; 2],
    ) {
        let Some(owned) = self.owned_catalog.replace(versions) else {
            return;
        };
        for (reference, identity) in previous.into_iter().zip(owned) {
            let Ok(key) = crate::selection::catalog::metadata_path(&reference) else {
                continue;
            };
            if reference.id == self.selected.manifest.id
                || reference.id == self.selected.intents.id
                || reference.length != identity.size
                || crate::selection::objects::version(&identity).ok() != reference.version
            {
                continue;
            }
            self.retirement.defer(
                generation,
                super::retirement::Tier::Control,
                key.0,
                identity,
                reference.digest,
            );
        }
    }
}
