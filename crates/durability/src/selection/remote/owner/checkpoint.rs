//! A backup and a terminal offer both need proof of the exact runtime cut.
//! Only a backup retains the live private worker after verification.
use super::{
    Arc, CacheOwner, CloudSelection, Command, Identity, MidgeError, MidgeResult, OperationDeadline,
    Root, SelectedWalPrefix, Writer,
};
use crate::selection::{
    invalid, local,
    remote::{Purpose, Selected},
    wal::initial_prefix,
};

/// Positions observed together under the runtime's mutation barrier.
pub struct CloudCheckpoint {
    pub installed: Arc<CloudSelection>,
    pub prefix: SelectedWalPrefix,
    pub cloud_through: u64,
    pub applied: u64,
    pub deadline: OperationDeadline,
}

impl CloudCheckpoint {
    pub(in crate::selection::remote) fn verify(
        &self,
        writer: &Writer,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Selected> {
        writer.check()?;
        if !self.installed.matches_catalog(writer) || self.installed.has_pending_intents() {
            return Err(MidgeError::Fenced(
                "cloud checkpoint catalog changed".into(),
            ));
        }
        self.check_prefix(writer)?;
        let mut through = self.cloud_through;
        for (family, _) in writer.catalog.families() {
            through = through.max(writer.catalog.family_frontier(family)?);
        }
        if through != self.applied {
            return Err(MidgeError::Fenced(
                "cloud checkpoint does not cover the applied cut".into(),
            ));
        }
        let (control, version) = writer.store.load(&writer.store.io(deadline).control)?;
        writer
            .store
            .check_namespaces(Purpose::Shared, writer.current.namespace, deadline)?;
        if control != writer.current
            || version != writer.version
            || control.selected.digest != writer.selected.identity()?
        {
            return Err(MidgeError::Fenced("cloud checkpoint writer changed".into()));
        }
        Ok(control.selected)
    }

    // A timed-out backup caller can resume writes before this command runs.
    // Never rotate the private WAL here. Its empty header binds the exact tip.
    fn check_prefix(&self, writer: &Writer) -> MidgeResult<()> {
        let cache = writer
            .cache
            .as_ref()
            .ok_or_else(|| invalid("missing private cache"))?;
        let private = local::read(cache.fs.as_ref(), writer.selected.database)?;
        let prefix = self.prefix;
        let empty = initial_prefix(&private, prefix.segment_id, writer.tip)?;
        let wal = writer
            .tip
            .map_or(writer.selected.anchor_sequence, |tip| tip.last_sequence);
        if private.epoch != writer.current.epoch
            || private.owner != writer.current.owner
            || private.active != Some(empty)
            || private.sequence_limit != writer.selected.sequence_limit
            || prefix.writer_epoch != private.epoch
            || prefix.sequence_limit != private.sequence_limit
            || prefix.end_offset != empty.end
            || prefix.through != wal.max(writer.sequence_floor)
            || self.cloud_through != wal
        {
            return Err(MidgeError::Fenced(
                "cloud checkpoint requires a drained private prefix".into(),
            ));
        }
        Ok(())
    }
}

impl CacheOwner {
    /// Consume this owner after draining and closing the private WAL. Only
    /// the named target may accept the confirmed cut during the live lease.
    ///
    /// # Errors
    /// Refuses a stale checkpoint or an open or undrained cache. An uncertain
    /// outcome must be resolved from shared control. Never release on failure.
    pub fn offer_handoff(self, target: Identity, checkpoint: CloudCheckpoint) -> MidgeResult<Root> {
        let deadline = checkpoint.deadline;
        self.finish(&deadline, "handoff", |reply| Command::Offer {
            target,
            checkpoint,
            reply,
        })
    }
}

impl Writer {
    pub(super) fn offer_checkpoint(
        self,
        target: Identity,
        checkpoint: &CloudCheckpoint,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| invalid("missing private cache"))?;
        cache.check()?;
        cache.require_drained(self.tip)?;
        checkpoint.verify(&self, deadline)?;
        cache.check()?;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud handoff expired".into()));
        }
        let offered = self.selected.clone();
        self.offer_handoff(target, &offered, deadline)?;
        Ok(offered)
    }
}
