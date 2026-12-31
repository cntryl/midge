//! Planned handoff travels on the same versioned control as publication.
//! A pending offer grants no authority. Acceptance must replace that exact
//! revision. Fresh-cache acceptance reserves directly above the offered root.
use super::{
    Control, ControlStore, Identity, Instant, MidgeError, MidgeResult, ObjectMetadata,
    OperationDeadline, Root, Snapshot, WalReadWindow, Writer,
};
use crate::lease::handoff::RECORD_KEY;
use crate::selection::{local::CacheJournal, RecoveredWal};
use cntryl_midge_core::{common::resource_budget::ResourceBudget, io::Fs};
use cntryl_midge_storage::StoragePrecondition;
use std::sync::Arc;

pub struct Handoff<'a> {
    store: &'a ControlStore,
    owner: Identity,
    control: Control,
    version: ObjectMetadata,
    selected: Snapshot,
    valid_until: Instant,
}

impl Writer {
    /// Consume the incumbent after admission has stopped and all logged writes
    /// and unlogged family flushes have reached the supplied shared selection.
    /// The coordinator owns the drain. This step checks its exact final root.
    ///
    /// # Errors
    /// Refuses a stale cut or invalid target. On uncertainty the incumbent must
    /// stop. Its target can recover the pending offer from the control object.
    pub fn offer_handoff(
        mut self,
        target: Identity,
        drained: &Root,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        if target == [0; 16] || target == self.current.owner {
            return Err(MidgeError::InvalidArgument("invalid handoff target".into()));
        }
        if drained != &self.selected {
            return Err(MidgeError::Fenced("handoff selection changed".into()));
        }
        let offer = Control {
            handoff: Some(target),
            ..self.current.successor()?
        };
        self.apply(offer, deadline)
    }
}

impl ControlStore {
    /// Read the live incumbent and its verified shared cut before coordinating
    /// preparation. A mailbox record by itself never establishes ownership.
    ///
    /// # Errors
    /// Rejects expiry, a terminal offer or a mismatched control and selection.
    pub fn handoff_source(
        &self,
        max_frame_bytes: usize,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        self.handoff_source_with_window(max_frame_bytes, None, deadline)
    }

    /// Recheck the serving writer using the startup recovery reservation.
    /// # Errors
    /// Rejects expiry, a terminal offer or mismatched control and selection.
    pub fn handoff_source_with_window(
        &self,
        max_frame_bytes: usize,
        window: Option<&WalReadWindow>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        let (control, _, selected) =
            self.read_bounded(super::Purpose::Shared, deadline, max_frame_bytes, window)?;
        if control.owner != selected.root.owner
            || control.epoch != selected.root.epoch
            || control.expires <= self.clock.now_millis().saturating_add(self.skew)
            || control.handoff.is_some()
            || control.recovering_cache.is_some()
        {
            return Err(MidgeError::LeaseUnavailable(
                "no serving cloud incumbent".into(),
            ));
        }
        Ok(selected.root)
    }

    /// Read a versioned, bounded coordination message on the control prefix.
    ///
    /// # Errors
    /// Rejects malformed extents. A message replaced during the pinned read
    /// is read again until the deadline.
    pub fn handoff_message(
        &self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<(Vec<u8>, ObjectMetadata)>> {
        let io = self.io(deadline).control;
        loop {
            let Some(version) = io.range_identity(RECORD_KEY)? else {
                return Ok(None);
            };
            if version.size == 0 || version.size > 4096 {
                return Err(super::invalid("handoff mailbox extent"));
            }
            // Both writers replace this message while the other one polls it.
            match io.get_identity_range(RECORD_KEY, version.clone()) {
                Ok(Some(bytes)) => return Ok(Some((bytes, version))),
                Ok(None) | Err(MidgeError::WriteConflict(_)) if !deadline.is_expired() => {}
                Ok(None) => {
                    return Err(MidgeError::WriteConflict(
                        "handoff mailbox disappeared".into(),
                    ))
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Compare and replace the coordination message. Only the selected
    /// control can authorize an actual promotion.
    ///
    /// # Errors
    /// Refuses uncertain receipts and invalid message sizes.
    pub fn replace_handoff_message(
        &self,
        previous: Option<&ObjectMetadata>,
        body: &[u8],
        deadline: &OperationDeadline,
    ) -> MidgeResult<bool> {
        if body.is_empty() || body.len() > 4096 {
            return Err(super::invalid("handoff mailbox extent"));
        }
        let condition = previous
            .cloned()
            .map_or(StoragePrecondition::IfAbsent, StoragePrecondition::IfMatch);
        let io = self.io(deadline).control;
        if let Err(error) = io.put_with_precondition(RECORD_KEY, body.to_vec(), &condition) {
            match self.handoff_message(deadline) {
                Ok(Some((actual, _))) if actual == body => return Ok(true),
                Ok(Some((_, current))) if Some(&current) != previous => return Ok(false),
                _ => {
                    return Err(MidgeError::LeaseIndeterminate(format!(
                        "cloud handoff mailbox update: {error}"
                    )))
                }
            }
        }
        Ok(true)
    }

    /// Read the exact offer for this candidate. The candidate must verify the
    /// referenced history and prepare its cache before accepting the offer.
    ///
    /// # Errors
    /// Fails closed on corrupt control data, a different target or expiry.
    pub fn pending_handoff(
        &self,
        owner: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Handoff<'_>> {
        self.pending_handoff_bounded(owner, crate::wal::frame::WAL_MAX_RECORD_LEN, deadline)
    }

    /// Pin a directed offer within the candidate's decoder workspace.
    ///
    /// # Errors
    /// Refuses an expired or foreign offer and oversized selected frames.
    pub fn pending_handoff_bounded(
        &self,
        owner: Identity,
        max_frame_bytes: usize,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Handoff<'_>> {
        self.pending_handoff_with_window(owner, max_frame_bytes, None, deadline)
    }

    /// Pin a directed offer using the startup recovery reservation.
    /// # Errors
    /// Refuses an expired or foreign offer and oversized selected frames.
    pub fn pending_handoff_with_window(
        &self,
        owner: Identity,
        max_frame_bytes: usize,
        window: Option<&WalReadWindow>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Handoff<'_>> {
        let (control, version, selected) =
            self.read_bounded(super::Purpose::Shared, deadline, max_frame_bytes, window)?;
        if control.handoff != Some(owner) {
            return Err(MidgeError::Fenced("no handoff for this writer".into()));
        }
        let valid_until = self.valid_until(control.expires.saturating_sub(self.skew))?;
        let offer = Handoff {
            store: self,
            owner,
            control,
            version,
            selected,
            valid_until,
        };
        offer.check()?;
        Ok(offer)
    }
}

impl Handoff<'_> {
    /// Accept into an empty cache with bounded replay before engine admission.
    ///
    /// # Errors
    /// Rejects a changed offer, an occupied cache or an uncheckpointable WAL.
    pub fn accept_checkpoint_cache(
        self,
        fs: Arc<dyn Fs>,
        budget: super::ReplayBudget<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Writer, CacheJournal, super::CacheReplay)> {
        self.check()?;
        self.store
            .open_checkpoint_offer(fs, self.owner, budget, deadline, Some(&self))
    }

    pub(super) fn check(&self) -> MidgeResult<()> {
        if self
            .store
            .clock
            .now_millis()
            .saturating_add(self.store.skew)
            >= self.control.expires
            || Instant::now() >= self.valid_until
        {
            return Err(MidgeError::Fenced("handoff expired".into()));
        }
        Ok(())
    }

    #[must_use]
    pub fn selected(&self) -> &Root {
        &self.selected.root
    }

    pub(super) fn verify(
        &self,
        owner: Identity,
        current: &Control,
        version: &ObjectMetadata,
        snapshot: &Snapshot,
    ) -> MidgeResult<()> {
        self.check()?;
        if self.owner != owner
            || self.control != *current
            || self.version != *version
            || self.selected.root != snapshot.root
        {
            return Err(MidgeError::Fenced("handoff offer changed".into()));
        }
        Ok(())
    }

    /// Accept this exact offer into an empty cache. Settle proven outputs,
    /// replay shared history and reserve above both offered limits in one
    /// conditional ownership change.
    ///
    /// # Errors
    /// Refuses a changed or expired offer, occupied cache or unverified history.
    /// A failed publication may leave an incomplete local namespace. An
    /// uncertain response never grants a writer.
    pub fn accept_fresh_cache(
        self,
        fs: Arc<dyn Fs>,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Writer, CacheJournal, RecoveredWal)> {
        self.check()?;
        self.store
            .open_fresh_cache(fs, self.owner, memory, deadline, Some(&self))
    }

    /// # Errors
    /// A conflict, lost authority or unresolved response cannot grant a writer.
    pub fn accept(self, deadline: &OperationDeadline) -> MidgeResult<Writer> {
        self.check()?;
        self.store.claim(
            self.owner,
            &self.control,
            self.version,
            self.selected,
            deadline,
        )
    }
}
