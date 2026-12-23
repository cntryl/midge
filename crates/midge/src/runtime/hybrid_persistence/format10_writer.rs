//! What one writer must remember between its FORMAT 10 publications.

use super::format10_admission::Format10AdmissionStore;
use super::CloudMetadataMirrorContext;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_durability::lease::{CloudMetadataGeneration, LeaseError};
use uuid::Uuid;

/// The writer's publication turn. Every publication of one engine holds it from
/// staging until its pointer switch returns, so its holder knows that no other
/// publication of the same writer epoch is running.
#[derive(Default)]
pub(crate) struct Format10Writer {
    unanswered: Option<PointerSwitch>,
}

/// A pointer switch whose result is unknown. It can still take effect until
/// the pointer leaves `previous`.
struct PointerSwitch {
    publication_id: Uuid,
    previous: Option<CloudMetadataGeneration>,
    generation: CloudMetadataGeneration,
}

impl Format10Writer {
    /// Whether an earlier switch could still select this publication.
    pub(super) fn may_select(&self, publication_id: Uuid) -> bool {
        self.unanswered
            .as_ref()
            .is_some_and(|switch| switch.publication_id == publication_id)
    }

    /// Call before sending the switch, so that no early return can lose it.
    pub(super) fn begin_switch(
        &mut self,
        publication_id: Uuid,
        previous: Option<&CloudMetadataGeneration>,
        generation: &CloudMetadataGeneration,
    ) {
        self.unanswered = Some(PointerSwitch {
            publication_id,
            previous: previous.cloned(),
            generation: generation.clone(),
        });
    }

    /// The switch took effect or never can. An uncertain slot update may keep
    /// the slot for now, but must not turn a proven commit into an error.
    pub(super) fn finish_switch(&mut self, context: &CloudMetadataMirrorContext<'_>) {
        let Some(switch) = self.unanswered.take() else {
            return;
        };
        let publication_id = switch.publication_id;
        let admission = Format10AdmissionStore::new(context.cloud, context.deadline);
        if let Err(error) = admission.finish(publication_id) {
            tracing::warn!(%error, %publication_id, "retaining unsettled FORMAT 10 stage reservation");
        }
    }

    /// Settle the unanswered switch before anything new is staged, so that
    /// unanswered switches never hold more than one slot. Returns whether the
    /// caller must read the pointer again.
    ///
    /// The switch is conditional on `previous`. Once the pointer has left it,
    /// the switch has either taken effect or never can. Until then, sending the
    /// same switch again is the only way to move the pointer without a slot.
    pub(super) fn settle_unanswered(
        &mut self,
        context: &CloudMetadataMirrorContext<'_>,
        selected: Option<&CloudMetadataGeneration>,
    ) -> MidgeResult<bool> {
        let Some(switch) = &self.unanswered else {
            return Ok(false);
        };
        if switch.previous.as_ref() != selected {
            self.finish_switch(context);
            return Ok(false);
        }
        match context.authority.store.publish_committed_metadata(
            context.authority.holder_id,
            context.authority.writer_epoch,
            switch.previous.as_ref(),
            switch.generation.clone(),
            context.deadline.remaining(),
        ) {
            // A rejection can mean that `selected` came from a stale cache.
            Ok(()) | Err(LeaseError::AcquisitionFailed(_)) => Ok(true),
            Err(error) => Err(error.into_validation_error("unanswered metadata pointer switch")),
        }
    }
}
