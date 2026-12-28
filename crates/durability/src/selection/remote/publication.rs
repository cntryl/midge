//! Changes to family frontiers and table membership are single control edits.
use super::{
    history, invalid, BlockingCloud, Catalog, Identity, MidgeResult, OperationDeadline, Writer,
};
use crate::selection::table::VerifiedTable;

impl Writer<'_> {
    /// Bind a flush of the caller's complete frozen family through this cut.
    ///
    /// # Errors
    /// Rejects split transactions, foreign outputs, stale selections and failed I/O.
    pub fn prepare_flush(
        &mut self,
        id: Identity,
        through: u64,
        outputs: Vec<VerifiedTable>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        let family = outputs
            .first()
            .ok_or_else(|| invalid("missing flush output"))?
            .id()
            .family;
        let io = BlockingCloud::new(&self.store.cloud, deadline);
        history::walk(&io, &self.selected, &self.catalog, |txn, _| {
            if txn.family == family && txn.begin <= through && txn.commit > through {
                return Err(invalid("flush splits selected transaction"));
            }
            Ok(())
        })?;
        self.edit_catalog(id, deadline, |catalog| {
            catalog.stage(id, vec![], 0, Some(through), outputs)
        })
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
