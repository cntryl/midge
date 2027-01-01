// Responsibilities for this WAL actor slice stay within the actor namespace.
//
// The journal worker seals the open segment, creates the next one and selects
// both with one root replacement. A failure after the request reached the
// worker leaves the outcome unknown, so it fences and names the open segment
// as sealed; every refusal before that leaves the segment writable.
use super::{WalActor, WalRotationReceipt, WalTransitionOperation};
use crate::runtime::state::RuntimeState;
use crate::runtime::wal_transition::WalSealTicket;
use cntryl_midge_core::common::{MidgeError, MidgeResult};

impl WalActor {
    pub(crate) fn check_cloud_position(&self, state: &RuntimeState) -> MidgeResult<()> {
        let selected = self
            .writer()
            .and_then(cntryl_midge_durability::wal::WalWriter::selected_prefix);
        if selected != state.wal.selected
            || selected.is_none_or(|prefix| prefix.writer_epoch != self.current_epoch)
        {
            return Err(MidgeError::Fenced("private WAL position changed".into()));
        }
        Ok(())
    }

    pub(crate) fn submit_selected_seal(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
        commits: Option<std::sync::Arc<cntryl_midge_core::telemetry::CommitLinks>>,
    ) -> MidgeResult<
        crossbeam::channel::Receiver<
            MidgeResult<cntryl_midge_durability::selection::remote::PrivateSeal>,
        >,
    > {
        self.check_seal_ticket(state, ticket)?;
        self.submit_seal(state, ticket, |owner| owner.seal(commits))
    }

    fn check_seal_ticket(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
    ) -> MidgeResult<()> {
        self.ensure_transition_authority(state)?;
        if let Err(error) = self.check_cloud_position(state) {
            self.fence_transition(state, error.to_string());
            return Err(error);
        }
        if ticket.segment_id() != state.wal.open_segment()
            || ticket.next_segment_id() != state.wal.next_segment_id()
            || ticket.max_sequence() != self.open_segment_max_sequence()
        {
            let error = MidgeError::Internal("private seal ticket changed".into());
            self.fence_transition(state, error.to_string());
            return Err(error);
        }
        Ok(())
    }

    /// Seal the open segment in the private log alone.
    pub(crate) fn submit_private_seal(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
        timeout: std::time::Duration,
    ) -> MidgeResult<cntryl_midge_durability::selection::remote::PrivateCutReceipt> {
        self.check_seal_ticket(state, ticket)?;
        self.submit_seal(state, ticket, |owner| match owner.seal_private(timeout) {
            // A full journal queue took nothing, like a full control queue.
            Err(MidgeError::WriteStall(stall)) => Err(MidgeError::Busy(stall.to_string())),
            result => result,
        })
    }

    fn submit_seal<T>(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
        submit: impl FnOnce(&cntryl_midge_durability::selection::remote::CacheOwner) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let owner = state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner".into()))?;
        self.begin_io_transition(WalTransitionOperation::CloudFlush)?;
        match submit(owner) {
            Ok(reply) => Ok(reply),
            Err(error @ MidgeError::Busy(_)) => {
                self.cancel_reversible_cloud_flush(ticket)?;
                Err(error)
            }
            Err(error) => {
                self.fence_with_cause(state, error.to_string(), true);
                Err(error)
            }
        }
    }

    pub(crate) fn finish_selected_seal(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
        next: cntryl_midge_durability::wal::traits::SelectedWalPrefix,
    ) -> MidgeResult<WalRotationReceipt> {
        self.begin_io_transition(WalTransitionOperation::Rotate)?;
        self.mark_transition_sealed(ticket.segment_id());
        self.ensure_transition_authority(state)?;
        if state.wal.open_segment() != ticket.segment_id()
            || next.writer_epoch != self.current_epoch
            || next.segment_id != ticket.next_segment_id()
            || next.through != ticket.max_sequence()
            || next.end_offset == 0
            || self
                .writer()
                .and_then(cntryl_midge_durability::wal::WalWriter::selected_prefix)
                != Some(next)
        {
            return Err(MidgeError::Internal(
                "private WAL seal receipt mismatch".into(),
            ));
        }
        self.finish_io_transition()?;
        state.wal.selected = Some(next);
        self.counters
            .record(cntryl_midge_core::telemetry::metrics::Metrics::record_wal_flush);
        Ok(WalRotationReceipt {
            sealed_segment: ticket.segment_id(),
            next_segment: next.segment_id,
            max_sequence: next.through,
        })
    }

    fn ensure_transition_authority(&mut self, state: &mut RuntimeState) -> MidgeResult<()> {
        if let Err(error) = self.ensure_lease_validity() {
            self.fence_with_cause(
                state,
                error.to_string(),
                matches!(error, MidgeError::Fenced(_)),
            );
            return Err(error);
        }
        Ok(())
    }
}
