//! Workers can verify sealed uploads concurrently without writer authority.
//! Only the live writer can attach a verified successor to its current chain.
use super::{
    history, BlockingCloud, ControlStore, Identity, Link, MidgeError, MidgeResult,
    OperationDeadline, RemoteStores, Root, Writer,
};
use crate::selection::{
    invalid, local,
    namespace::Namespace,
    wal::{self, Transaction},
    Prefix,
};
use crate::wal::encoding::TxnBatchRecord;
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::io::{FsError, ReadFs};

mod cache;
#[cfg(test)]
pub(in crate::selection) use cache::CachePublication;
pub(in crate::selection) use cache::{CacheUpload, StagedCacheWal};

#[derive(Clone)]
pub struct UploadPlan {
    stores: RemoteStores,
    namespace: Identity,
    reservation: Root,
    sequence_floor: u64,
    segment_floor: u64,
}

pub struct StagedWal {
    // The WAL prefix alone cannot identify the control that issued the grant.
    stores: RemoteStores,
    namespace: Identity,
    database: Identity,
    owner: Identity,
    epoch: u64,
    previous: Option<Link>,
    prefix: Prefix,
    proof: history::UploadProof,
}

/// A remote selection and the private log position at its ordered barrier.
/// Later appends can already be in flight on the successor.
pub struct CacheBarrier {
    pub selected: Root,
    pub tip: Option<Link>,
    pub next: SelectedWalPrefix,
}

#[derive(Clone, Copy)]
enum Stage {
    New,
    Recover,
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
        self.stage_prefix(fs, prefix, previous, memory, deadline, Stage::New)
            .map(|(staged, _)| staged)
    }

    fn stage_prefix(
        &self,
        fs: &dyn ReadFs,
        prefix: Prefix,
        previous: Option<Link>,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        mode: Stage,
    ) -> MidgeResult<(StagedWal, ResourceReservation)> {
        let bytes = usize::try_from(prefix.end).map_err(|_| invalid("cached WAL extent"))?;
        let resident =
            memory.reserve_with_capacity_check(bytes.saturating_mul(3), "cached WAL upload")?;
        let path = local::segment_path(prefix.segment);
        let file = fs
            .open_read(&path)
            .map_err(|e| e.into_midge_for_existing_file(&path.0))?;
        let body = file.read_at(0, prefix.end).map_err(FsError::into_midge)?;
        let staged = self.stage_body(&body, prefix, previous, deadline, mode)?;
        Ok((staged, resident))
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
        self.stage_body(bytes, prefix, previous, deadline, Stage::New)
    }

    fn stage_body(
        &self,
        bytes: &[u8],
        prefix: Prefix,
        previous: Option<Link>,
        deadline: &OperationDeadline,
        mode: Stage,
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
        self.stores
            .check_prefix(&self.stores.wal, root.database, self.namespace, deadline)?;
        let io = BlockingCloud::new(&self.stores.wal, deadline);
        let key = history::key(prefix);
        // A previous worker may already have uploaded a segment that never
        // reached selection. Presence only avoids another create, so that
        // object is read back. Both paths make the same digest, transaction
        // and link checks.
        let proof = if matches!(mode, Stage::New) || io.range_identity(&key)?.is_none() {
            // Success means the provider holds exactly these bytes.
            io.put_immutable_terminal(&key, bytes)?;
            history::prove_uploaded(&io, root, prefix, previous, self.sequence_floor, bytes)?
        } else {
            history::verify_upload(&io, root, prefix, previous, self.sequence_floor)?
        };
        Ok(StagedWal {
            stores: self.stores.clone(),
            namespace: self.namespace,
            database: root.database,
            epoch: root.epoch,
            owner: root.owner,
            prefix,
            previous,
            proof,
        })
    }
}

impl Writer {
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
            stores: self.store.stores.clone(),
            namespace: self.current.namespace,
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
            || staged.namespace != self.current.namespace
            || !staged.stores.same_handles(&self.store.stores)
        {
            return Err(MidgeError::Fenced("foreign WAL upload".into()));
        }
        if staged.previous != self.tip {
            return Err(invalid("unselected WAL predecessor"));
        }
        for &txn in staged.proof.first.values() {
            self.catalog.admit_append(txn)?;
        }
        self.check_staging(deadline)?;
        let io = self.store.io(deadline);
        let (pages, head) = history::extend(
            &io.wal,
            self.history_head.take(),
            &mut candidate,
            staged.prefix,
            staged.proof.summary.link,
            staged.proof.version.clone(),
        )?;
        let previous = self.selected.generation;
        self.publish_verified(candidate, deadline)?;
        self.retirement.defer_history(previous, pages);
        self.history_head = Some(head);
        self.tip = Some(staged.proof.summary.link);
        Ok(())
    }
}

impl ControlStore {
    /// Extend a private candidate only. The new owner and every recovered
    /// segment become visible together, through one conditional replacement.
    pub(super) fn stage_suffix(
        &self,
        fs: &dyn ReadFs,
        cache: &Root,
        namespace: Identity,
        snapshot: &mut super::Snapshot,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<history::Pages>> {
        let mut replaced: Option<history::Pages> = None;
        let mut head = None;
        let plan = UploadPlan {
            stores: self.stores.clone(),
            namespace,
            reservation: cache.clone(),
            sequence_floor: cache.anchor_sequence,
            segment_floor: cache.retired,
        };
        let io = self.io(deadline);
        crate::selection::history::unpublished_prefixes(fs, cache, snapshot.tip, |prefix| {
            let (staged, _resident) =
                plan.stage_prefix(fs, prefix, snapshot.tip, memory, deadline, Stage::Recover)?;
            let link = staged.proof.summary.link;
            // Each intermediate history head has a distinct immutable name.
            snapshot.root.publication = *uuid::Uuid::new_v4().as_bytes();
            let (mut pages, next) = history::extend(
                &io.wal,
                head.take(),
                &mut snapshot.root,
                prefix,
                link,
                staged.proof.version,
            )?;
            if let Some(mut earlier) = replaced.take() {
                earlier.stored.append(&mut pages.stored);
                earlier.chain = pages.chain;
                pages = earlier;
            }
            replaced = Some(pages);
            head = Some(next);
            snapshot.tip = Some(link);
            Ok(())
        })?;
        let active = cache
            .active
            .ok_or_else(|| invalid("missing active cache segment"))?;
        if !snapshot
            .tip
            .is_some_and(|link| link.segment == active.segment && link.digest == active.digest)
        {
            return Err(invalid("incomplete cache recovery"));
        }
        Ok(replaced)
    }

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
        let io = self.io(deadline);
        history::walk(&io.wal, &snapshot.root, &snapshot.catalog, visit)?;
        Ok(snapshot.root)
    }
}
