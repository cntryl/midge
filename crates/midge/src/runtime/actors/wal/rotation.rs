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
        let owner = state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner".into()))?;
        self.begin_io_transition(WalTransitionOperation::CloudFlush)?;
        match owner.seal(commits) {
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

    /// Rotate to a new WAL segment and return the immutable receipt that the
    /// event-loop transition protocol must register before it can accept more
    /// durable work.
    ///
    /// Requires a [`WalSealTicket`], which only the transition protocol can
    /// mint, so a segment cannot be sealed on disk without a runtime owner.
    /// On return the actor is either `Open` (nothing irreversible happened) or
    /// `Fenced` (an irreversible step happened and the rotation did not
    /// complete); it is never left mid-transition.
    pub(crate) fn rotate(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
    ) -> MidgeResult<WalRotationReceipt> {
        let result = self.rotate_with_ticket(state, ticket);
        debug_assert!(
            self.is_open() || self.is_fenced(),
            "WAL rotation must settle in Open or Fenced"
        );
        result
    }

    fn rotate_with_ticket(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
    ) -> MidgeResult<WalRotationReceipt> {
        self.ensure_transition_authority(state)?;
        // A fenced WAL refuses with its fence before comparing the ticket:
        // the ledger may already have recorded the rotation that fenced it.
        if self.is_fenced() {
            return Err(self
                .io_error()
                .unwrap_or_else(|| MidgeError::RecoveryFailed("the WAL is fenced".to_string())));
        }
        let old_segment = state.wal.open_segment();
        let next_segment = state.wal.next_segment_id();
        let max_sequence = self.open_segment_max_sequence();
        if ticket.segment_id() != old_segment
            || ticket.next_segment_id() != next_segment
            || ticket.max_sequence() != max_sequence
        {
            let error = MidgeError::Internal(format!(
                "WAL seal ticket (segment {}, next {}, max sequence {}) disagrees with the actor (segment {old_segment}, next {next_segment}, max sequence {max_sequence})",
                ticket.segment_id(),
                ticket.next_segment_id(),
                ticket.max_sequence()
            ));
            self.fence_transition(state, error.to_string());
            return Err(error);
        }

        let prefix = state
            .wal
            .selected
            .ok_or_else(|| MidgeError::Fenced("no journal to rotate".into()))?;
        self.rotate_selected(state, ticket, prefix)
    }

    fn rotate_selected(
        &mut self,
        state: &mut RuntimeState,
        ticket: &WalSealTicket,
        prefix: cntryl_midge_durability::wal::traits::SelectedWalPrefix,
    ) -> MidgeResult<WalRotationReceipt> {
        // Refuse before the first effect. The open segment stays writable.
        if self.history_pressure().full {
            return Err(MidgeError::Busy(
                "flush the oldest families before sealing another WAL segment".into(),
            ));
        }
        self.begin_io_transition(WalTransitionOperation::Rotate)?;
        self.mark_transition_sealed(prefix.segment_id);
        let result = self
            .writer()
            .and_then(|writer| writer.rotate_selected(prefix, self.storage_io_timeout))
            .ok_or_else(|| MidgeError::Internal("journal worker lost rotation capability".into()))
            .and_then(std::convert::identity)
            .and_then(|next| {
                if next.writer_epoch != self.current_epoch
                    || next.segment_id != ticket.next_segment_id()
                    || next.through != prefix.through
                    || next.end_offset == 0
                {
                    return Err(MidgeError::Internal(
                        "journal rotation receipt mismatch".into(),
                    ));
                }
                self.ensure_lease_validity()?;
                self.finish_io_transition()?;
                state.wal.selected = Some(next);
                Ok(WalRotationReceipt {
                    sealed_segment: prefix.segment_id,
                    next_segment: next.segment_id,
                    max_sequence: ticket.max_sequence(),
                })
            });
        result.inspect_err(|error| self.fence_transition(state, error.to_string()))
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
