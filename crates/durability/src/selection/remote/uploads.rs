//! Workers can verify sealed uploads concurrently without writer authority.
//! Only the live writer can attach a verified successor to its current chain.
use super::{
    history, BlockingCloud, CloudStorage, ControlStore, Identity, Link, MidgeError, MidgeResult,
    OperationDeadline, Root, Writer,
};
use crate::selection::{
    invalid,
    wal::{self, Summary, Transaction},
    Prefix,
};
use crate::wal::encoding::TxnBatchRecord;
use std::sync::Arc;

#[derive(Clone)]
pub struct UploadPlan {
    cloud: Arc<CloudStorage>,
    reservation: Root,
    sequence_floor: u64,
    segment_floor: u64,
}

pub struct StagedWal {
    cloud: Arc<CloudStorage>,
    database: Identity,
    owner: Identity,
    epoch: u64,
    previous: Option<Link>,
    prefix: Prefix,
    summary: Summary,
    version: String,
}

impl UploadPlan {
    /// Upload a complete segment and verify it in bounded ranges. The caller
    /// owns admission for the resident segment and provider upload buffers.
    ///
    /// # Errors
    /// Refuses a foreign writer, unreserved ID, bad link or incomplete upload.
    pub fn stage(
        &self,
        bytes: &[u8],
        prefix: Prefix,
        previous: Option<Link>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<StagedWal> {
        let root = &self.reservation;
        if prefix.segment <= self.segment_floor
            || prefix.segment > root.segment_limit
            || prefix.end != bytes.len() as u64
            || prefix.digest != crate::selection::digest(bytes)
        {
            return Err(invalid("unreserved or changed WAL upload"));
        }
        wal::check_writer(root, prefix.segment, previous, bytes)?;
        let io = BlockingCloud::new(&self.cloud, deadline);
        io.put_immutable_terminal(&history::key(prefix), bytes)?;
        let (summary, version) =
            history::verify_upload(&io, root, prefix, previous, self.sequence_floor)?;
        Ok(StagedWal {
            cloud: self.cloud.clone(),
            database: root.database,
            epoch: root.epoch,
            owner: root.owner,
            prefix,
            previous,
            summary,
            version,
        })
    }
}

impl Writer<'_> {
    #[must_use]
    pub fn wal_tip(&self) -> Option<Link> {
        self.tip
    }

    /// Issue independent staging capability for this epoch's selected limits.
    ///
    /// # Errors
    /// A new writer must first publish a fresh reservation.
    pub fn upload_plan(&self) -> MidgeResult<UploadPlan> {
        self.check()?;
        if self.selected.epoch != self.current.epoch
            || self.selected.segment_limit <= self.segment_floor
            || self.selected.sequence_limit <= self.sequence_floor
        {
            return Err(MidgeError::Busy(
                "reserve cloud IDs for this writer first".into(),
            ));
        }
        Ok(UploadPlan {
            cloud: self.store.cloud.clone(),
            reservation: self.selected.clone(),
            sequence_floor: self.sequence_floor,
            segment_floor: self.segment_floor,
        })
    }

    /// # Errors
    /// Withholds selection on a gap, a stale worker, changed object or lost authority.
    pub fn publish_wal(
        &mut self,
        publication: Identity,
        staged: &StagedWal,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let mut candidate = self.proposal(publication)?;
        if staged.owner != self.current.owner
            || staged.epoch != self.current.epoch
            || staged.database != candidate.database
            || !Arc::ptr_eq(&staged.cloud, &self.store.cloud)
        {
            return Err(MidgeError::Fenced("foreign WAL upload".into()));
        }
        if staged.previous != self.tip
            || staged
                .summary
                .maxima
                .keys()
                .any(|id| !self.catalog.admits(*id))
        {
            return Err(invalid("unselected predecessor or inactive WAL family"));
        }
        let io = BlockingCloud::new(&self.store.cloud, deadline);
        history::extend(
            &io,
            &mut candidate,
            staged.prefix,
            staged.summary.clone(),
            staged.version.clone(),
        )?;
        self.publish_verified(candidate, deadline)?;
        self.tip = Some(staged.summary.link);
        Ok(())
    }
}

impl ControlStore {
    /// Verify all selected objects before emitting the first record. A caller
    /// discards its in-progress recovery if the second pass fails.
    ///
    /// # Errors
    /// Propagates any mismatch, provider failure or apply error.
    pub fn replay(
        &self,
        deadline: &OperationDeadline,
        visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Root> {
        let (_, _, snapshot) = self.recover(deadline)?;
        let io = BlockingCloud::new(&self.cloud, deadline);
        history::walk(&io, &snapshot.root, &snapshot.catalog, visit)?;
        Ok(snapshot.root)
    }
}
