//! Changes to family frontiers and table membership are single control edits.
use super::{history, BlockingCloud, Catalog, Identity, MidgeResult, OperationDeadline, Writer};
use crate::selection::table::{FrozenFlush, VerifiedTable};

impl Writer<'_> {
    /// Bind a flush of the caller's complete frozen family through this cut.
    ///
    /// # Errors
    /// Rejects missing rows, split transactions, stale selections and failed I/O.
    pub fn prepare_flush(
        &mut self,
        id: Identity,
        flush: FrozenFlush<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        let io = BlockingCloud::new(&self.store.cloud, deadline);
        let cache = self.cache.clone();
        let pin = cache
            .as_ref()
            .map(|cache| cache.pin_family(flush.id().family, flush.through()))
            .transpose()?;
        history::walk(&io, &self.selected, &self.catalog, |txn, row| {
            flush.check(&self.catalog, txn, &row)
        })?;
        if let Some(cache) = &cache {
            let root = crate::selection::local::read(cache.fs.as_ref(), self.selected.database)?;
            super::cache::validate_cache(&io, &root, &self.selected)?;
            crate::selection::history::cache_suffix(
                cache.fs.as_ref(),
                &root,
                self.tip,
                &self.catalog,
                |txn, row| flush.check(&self.catalog, txn, &row),
            )?;
        }
        self.edit_catalog(id, deadline, |catalog| flush.stage(catalog, id))?;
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
        outputs: Vec<VerifiedTable>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.edit_catalog(id, deadline, |catalog| {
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
        let io = BlockingCloud::new(&self.store.cloud, deadline);
        let catalog = Catalog::read_cloud(&io, &self.selected)?;
        if history::retire(&io, &mut candidate, &catalog)? {
            self.publish_verified(candidate, deadline)?;
        }
        Ok(self.selected.retired)
    }
}
