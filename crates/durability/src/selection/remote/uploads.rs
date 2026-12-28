//! Workers can verify sealed uploads concurrently without writer authority.
//! Only the live writer can attach a verified successor to its current chain.
use super::{
    history, BlockingCloud, CloudStorage, ControlStore, Identity, Link, MidgeError, MidgeResult,
    OperationDeadline, Root, Writer,
};
use crate::selection::{
    invalid, local,
    namespace::Namespace,
    wal::{self, Transaction},
    Prefix,
};
use crate::wal::encoding::TxnBatchRecord;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsError, ReadFs};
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
    proof: history::UploadProof,
}

impl UploadPlan {
    /// Stage a sealed cache segment independently of the writer. Selection
    /// supplies the exact extent, digest and predecessor, even during rotation.
    ///
    /// # Errors
    /// Rejects an active or foreign segment, memory pressure, damage and
    /// provider failures. Only the live writer can publish the result.
    pub fn stage_cached(
        &self,
        fs: &dyn ReadFs,
        segment: u64,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<StagedWal> {
        let database = self.reservation.database;
        if !Namespace::read_local(fs)?.is_some_and(|ns| ns.matches_local(database, true)) {
            return Err(invalid("foreign upload cache"));
        }
        let cache = local::read(fs, database)?;
        if cache.epoch != self.reservation.epoch
            || cache.owner != self.reservation.owner
            || cache.remote_ancestor.is_none()
        {
            return Err(invalid("cache belongs to another writer"));
        }
        let (prefix, previous) = crate::selection::history::sealed_segment(fs, &cache, segment)?;
        let bytes = usize::try_from(prefix.end).map_err(|_| invalid("cached WAL extent"))?;
        let _resident = memory.reserve(bytes.saturating_mul(3), "cached WAL upload")?;
        let path = local::segment_path(segment);
        let file = fs
            .open_read(&path)
            .map_err(|e| e.into_midge_for_existing_file(&path.0))?;
        let body = file.read_at(0, prefix.end).map_err(FsError::into_midge)?;
        self.stage(&body, prefix, previous, deadline)
    }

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
        let proof = history::verify_upload(&io, root, prefix, previous, self.sequence_floor)?;
        Ok(StagedWal {
            cloud: self.cloud.clone(),
            database: root.database,
            epoch: root.epoch,
            owner: root.owner,
            prefix,
            previous,
            proof,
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
        if staged.previous != self.tip {
            return Err(invalid("unselected WAL predecessor"));
        }
        for &txn in staged.proof.first.values() {
            self.catalog.admit_append(txn)?;
        }
        let io = BlockingCloud::new(&self.store.cloud, deadline);
        history::extend(
            &io,
            &mut candidate,
            staged.prefix,
            staged.proof.summary.clone(),
            staged.proof.version.clone(),
        )?;
        self.publish_verified(candidate, deadline)?;
        self.tip = Some(staged.proof.summary.link);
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
