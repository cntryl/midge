//! Admit the candidate before cloning the selected catalog. Keep the charge
//! through verification and selection, including an ambiguous publication.
use super::{invalid, Catalog, Identity, MidgeResult, Placement, Proposal, Root};
use cntryl_midge_core::common::resource_budget::{
    ByteCounter, ResourceBudget, ResourceReservation,
};

// Allow spare tree slots, links, and a root even for a single new entry.
// An edit may also move every live table or pending output into retirement.
fn tree_bytes<T>(count: usize) -> usize {
    let slot = size_of::<T>().saturating_add(2 * size_of::<usize>());
    count
        .saturating_add(4)
        .saturating_mul(4)
        .saturating_mul(slot)
}

impl Catalog {
    pub(super) fn family_slots(&self) -> usize {
        let families = self.live.next_family as usize;
        tree_bytes::<(u32, String, u64, &str)>(families)
            .saturating_add(tree_bytes::<(u32, u64)>(families))
    }

    pub(in crate::selection) fn edit_slots(&self) -> usize {
        let mut tables = self
            .live
            .tables
            .len()
            .saturating_add(self.live.retired.len());
        let mut inputs = 0_usize;
        for proposal in self.intents.pending.values() {
            tables = tables.saturating_add(proposal.outputs.len());
            inputs = inputs.saturating_add(proposal.inputs.len());
        }
        // Account for the candidate maps, intent vectors and the temporary
        // uniqueness sets used to validate names, inputs and outputs.
        self.family_slots()
            .saturating_add(tree_bytes::<(Identity, Proposal, u32)>(
                self.intents.pending.len(),
            ))
            .saturating_add(tree_bytes::<(Identity, Placement, Identity)>(tables).saturating_mul(2))
            .saturating_add(tree_bytes::<(Identity, &Identity)>(inputs))
    }

    pub(in crate::selection) fn edit<T>(
        &self,
        selected: &Root,
        memory: &ResourceBudget,
        apply: impl FnOnce(&mut Self) -> MidgeResult<T>,
    ) -> MidgeResult<(Self, T, ResourceReservation)> {
        // Both selected lengths have already passed root validation. They
        // bound the string payloads copied into the candidate, including
        // provider versions that may be copied again during family retirement.
        let payload = usize::try_from(
            selected
                .manifest
                .length
                .saturating_add(selected.intents.length),
        )
        .map_err(|_| invalid("catalog extent"))?;
        let copying = self.edit_slots().saturating_add(payload.saturating_mul(2));
        let mut charge = memory.reserve(copying, "FORMAT 11 catalog candidate")?;
        let mut candidate = self.clone();
        candidate.verified_local = None;
        let result = apply(&mut candidate)?;

        // Measure the actual proposed pair without materializing a buffer.
        // The edit identity changes during preparation. Allow two maximum
        // MessagePack identities plus frame headers and checksums.
        let mut bytes = ByteCounter::default();
        rmp_serde::encode::write(&mut bytes, &candidate.live)
            .and_then(|()| rmp_serde::encode::write(&mut bytes, &candidate.intents))
            .map_err(|_| invalid("catalog measurement"))?;
        let framed = bytes.0.saturating_add(2 * (16 + 2 * size_of::<Identity>()));
        // Allow vector growth plus a transfer copy and the read-back used to
        // verify a newly staged object. No backend writes precede admission.
        let staging = candidate
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(framed.saturating_mul(4));
        charge.resize(copying.max(staging), "FORMAT 11 catalog staging")?;
        Ok((candidate, result, charge))
    }
}
