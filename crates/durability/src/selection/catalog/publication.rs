//! A prepared publication owns its inputs and proposed output identities.
//! The manifest still selects the inputs until the same ROOT update replaces
//! them and removes the intent. Retirement only records ownership for GC.
use super::{
    invalid, BTreeSet, Catalog, FamilyFrontier, Fs, FsError, FsPath, Identity, MidgeResult,
    Placement, Proposal, ReadFs, Root, VerifiedTable,
};
use crate::selection::table::DurableTable;

const RESIDUE_ENTRIES: usize = 1024;

impl Catalog {
    pub(in crate::selection) fn is_flush(&self, intent: Identity) -> bool {
        self.intents
            .pending
            .get(&intent)
            .is_some_and(|edit| edit.through.is_some())
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.intents.pending.len()
    }

    // Takeover installs every verified preparation before exposing any rows.
    // A pending flush can contain unlogged writes beyond the selected WAL.
    pub(in crate::selection) fn pending_flush_frontier(&self) -> u64 {
        self.intents
            .pending
            .values()
            .filter_map(|edit| edit.through)
            .max()
            .unwrap_or_default()
    }

    pub(in crate::selection) fn next_pending(&self) -> Option<Identity> {
        self.intents.pending.keys().next().copied()
    }

    pub(in crate::selection) fn compaction_inputs(&self, intent: Identity) -> &[Identity] {
        self.intents
            .pending
            .get(&intent)
            .map_or(&[], |edit| edit.inputs.as_slice())
    }

    pub(in crate::selection) fn retired_table(&self, id: Identity) -> Option<&VerifiedTable> {
        self.live.retired.get(&id)
    }

    pub(in crate::selection) fn retired_tables(&self) -> impl Iterator<Item = &VerifiedTable> {
        self.live.retired.values()
    }

    /// Entries that a later edit can drop. A deleted table needs no proof.
    /// Entries that this writer will never delete only explain residue: keep
    /// a limited number of them, and never delete a file because of the limit.
    pub(in crate::selection) fn prunable(
        &self,
        deleted: &BTreeSet<Identity>,
        awaiting: impl Fn(Identity) -> bool,
    ) -> Vec<Identity> {
        let mut excess = self.live.retired.len().saturating_sub(RESIDUE_ENTRIES);
        self.live
            .retired
            .keys()
            .copied()
            .filter(|id| {
                let unowned = excess > 0 && !awaiting(*id);
                if unowned {
                    excess -= 1;
                }
                unowned || deleted.contains(id)
            })
            .collect()
    }

    pub(in crate::selection) fn prune_retired(&mut self, ids: &[Identity]) {
        for id in ids {
            self.live.retired.remove(id);
        }
    }

    /// A writer that takes over may delete the tables it later replaces.
    pub(in crate::selection) fn adopt_tables(
        &mut self,
        cloud: &std::sync::Arc<cntryl_midge_storage::cloud::CloudStorage>,
    ) {
        let selected = self.live.tables.values_mut().map(|place| &mut place.table);
        for table in selected.chain(self.live.retired.values_mut()) {
            table.adopt(cloud);
        }
    }

    pub(in crate::selection) fn retired_tables_mut(
        &mut self,
    ) -> impl Iterator<Item = &mut VerifiedTable> {
        self.live.retired.values_mut()
    }

    pub(in crate::selection) fn selected_tables(&self) -> impl Iterator<Item = &VerifiedTable> {
        self.live
            .tables
            .values()
            .map(|p| &p.table)
            .chain(self.pending_outputs())
    }

    pub(in crate::selection) fn pending_outputs(&self) -> impl Iterator<Item = &VerifiedTable> {
        self.intents.pending.values().flat_map(|p| &p.outputs)
    }
    pub(in crate::selection) fn frozen(&self, family: u32, begin: u64) -> bool {
        self.intents
            .pending
            .values()
            .any(|p| p.family == family && p.through.is_some_and(|through| through >= begin))
    }

    pub fn tables(&self) -> impl Iterator<Item = (u32, &VerifiedTable)> {
        self.live.tables.values().map(|p| (p.level, &p.table))
    }

    /// Whether a live table has this exact verified content and binding.
    #[must_use]
    pub fn contains_live_table(&self, table: &VerifiedTable) -> bool {
        self.live
            .tables
            .get(&table.id().table)
            .is_some_and(|placement| &placement.table == table)
    }

    // The planner checks geometry against this exact catalog. No new objects
    // are created, so one ROOT change suffices and no recovery intent is needed.
    pub(in crate::selection) fn promote(
        &mut self,
        inputs: &[Identity],
        family: u32,
        level: u32,
    ) -> MidgeResult<()> {
        if inputs.is_empty() || self.pending_count() != 0 {
            return Err(invalid("empty promotion or pending table publication"));
        }
        for input in inputs {
            let placement = self
                .live
                .tables
                .get_mut(input)
                .ok_or_else(|| invalid("missing promotion input"))?;
            // A second occurrence of an input also fails the source check.
            if placement.table.id().family != family
                || placement.level.checked_add(1) != Some(level)
            {
                return Err(invalid("foreign or stale promotion input"));
            }
            placement.level = level;
        }
        Ok(())
    }

    /// Check a level-only publication against the captured immutable proofs.
    ///
    /// # Errors
    /// Rejects a changed family frontier, missing source or replaced object.
    pub fn verify_promotion(
        &self,
        previous: &Self,
        inputs: &[Identity],
        family: u32,
        level: u32,
    ) -> MidgeResult<()> {
        if self.family_frontier(family)? != previous.family_frontier(family)?
            || inputs.is_empty()
            || self.pending_count() != 0
            || self.live.tables.len() != previous.live.tables.len()
            || inputs.iter().any(|id| {
                previous
                    .live
                    .tables
                    .get(id)
                    .zip(self.live.tables.get(id))
                    .is_none_or(|(old, new)| {
                        old.table.id().family != family
                            || old.level.checked_add(1) != Some(level)
                            || new.level != level
                            || old.table != new.table
                    })
            })
        {
            return Err(invalid("incomplete or changed promotion receipt"));
        }
        Ok(())
    }

    #[must_use]
    pub fn retired(&self, table: Identity) -> bool {
        self.live.retired.contains_key(&table)
    }

    // Only an unsubmitted compute job can abandon its unique local output.
    // Never infer ownership from an extent, path, or directory listing.
    pub(in crate::selection) fn discard_candidate(
        &self,
        fs: &dyn Fs,
        output: &VerifiedTable,
    ) -> MidgeResult<()> {
        let id = output.id();
        if id.database != self.live.database
            || self.live.tables.contains_key(&id.table)
            || self.retired(id.table)
            || self
                .pending_outputs()
                .any(|table| table.id().table == id.table)
        {
            return Err(invalid("foreign or referenced compaction candidate"));
        }
        output.check_contents(fs)?;
        fs.remove_file(&FsPath::new(id.name()))
            .map_err(FsError::into_midge)
    }

    #[must_use]
    pub fn pending(&self, id: Identity) -> bool {
        self.intents.pending.contains_key(&id)
    }

    pub(in crate::selection) fn remove_only(&self, id: Identity) -> bool {
        self.intents.pending.get(&id).is_some_and(|intent| {
            intent.through.is_none() && !intent.inputs.is_empty() && intent.outputs.is_empty()
        })
    }

    pub(super) fn validate_intents(&self, root: &Root) -> MidgeResult<()> {
        let mut outputs = BTreeSet::new();
        let mut locked = BTreeSet::new();
        let mut flushing = BTreeSet::new();
        for (id, edit) in &self.intents.pending {
            if *id == [0; 16] || (edit.through.is_some() && edit.outputs.is_empty()) {
                return Err(invalid("empty publication"));
            }
            let FamilyFrontier::Live { through_sequence } = self.live.frontiers.get(edit.family)?
            else {
                return Err(invalid("intent for retired family"));
            };
            if let Some(through) = edit.through {
                if through <= through_sequence
                    || through > root.sequence_limit
                    || through == u64::MAX
                    || !flushing.insert(edit.family)
                    || !edit.inputs.is_empty()
                    || edit.level != 0
                {
                    return Err(invalid("invalid flush coverage"));
                }
            } else if edit.inputs.is_empty() {
                return Err(invalid("compaction lacks inputs"));
            }
            for input in &edit.inputs {
                let Some(placement) = self.live.tables.get(input) else {
                    return Err(invalid("missing compaction input"));
                };
                if !locked.insert(input) || placement.table.id().family != edit.family {
                    return Err(invalid("stale or conflicting compaction"));
                }
            }
            for output in &edit.outputs {
                output.validate_for(root)?;
                let table = output.id().table;
                if output.id().family != edit.family
                    || output.max_sequence > edit.through.unwrap_or(through_sequence)
                    || !outputs.insert(table)
                    || self.live.tables.contains_key(&table)
                    || self.retired(table)
                {
                    return Err(invalid("reused or unrelated output"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn check_files(&self, fs: &dyn ReadFs) -> MidgeResult<()> {
        for table in self.selected_tables() {
            table.check_contents(fs)?;
        }
        Ok(())
    }

    /// Make each new reference durable and check it. A proof covers only the
    /// identical table, and a prepared output was checked when it was staged
    /// or when this catalog was opened.
    pub(in crate::selection) fn sync_changes(
        &self,
        previous: &Self,
        fs: &dyn Fs,
        proven: &[DurableTable],
    ) -> MidgeResult<()> {
        for edit in self
            .intents
            .pending
            .iter()
            .filter(|(id, _)| !previous.pending(**id))
            .map(|(_, edit)| edit)
        {
            for output in &edit.outputs {
                if proven.iter().any(|proof| proof.table() == output) {
                    continue;
                }
                output.sync(fs)?;
                output.check_contents(fs)?;
            }
        }
        for (id, placement) in &self.live.tables {
            if !previous.live.tables.contains_key(id)
                && !previous
                    .pending_outputs()
                    .any(|prepared| *prepared == placement.table)
            {
                placement.table.check_contents(fs)?;
            }
        }
        Ok(())
    }

    pub(in crate::selection) fn stage(
        &mut self,
        id: Identity,
        inputs: Vec<Identity>,
        level: u32,
        through: Option<u64>,
        outputs: Vec<VerifiedTable>,
    ) -> MidgeResult<()> {
        // A complete merge can collect every row. Its exact, live inputs
        // identify the family and stay selected until this intent settles.
        // A flush always needs output proving its new coverage.
        let family = match (outputs.first(), through) {
            (Some(output), _) => output.id().family,
            (None, None) => {
                inputs
                    .first()
                    .and_then(|input| self.live.tables.get(input))
                    .ok_or_else(|| invalid("missing compaction input"))?
                    .table
                    .id()
                    .family
            }
            (None, Some(_)) => return Err(invalid("empty flush")),
        };
        if self.pending(id) {
            return Err(invalid("duplicate intent"));
        }
        self.intents.pending.insert(
            id,
            Proposal {
                family,
                inputs,
                level,
                through,
                outputs,
            },
        );
        Ok(())
    }

    /// Check and settle an intent that `stage` added to this same edit. ROOT
    /// selects the result directly, and no reader ever sees the intent.
    /// `root` is the one that this edit replaces.
    pub(in crate::selection) fn settle_staged(
        &mut self,
        id: Identity,
        root: &Root,
    ) -> MidgeResult<()> {
        self.validate_intents(root)?;
        self.settle(id)
    }

    pub(in crate::selection) fn settle(&mut self, id: Identity) -> MidgeResult<()> {
        let remove_only = self.remove_only(id);
        if remove_only {
            cntryl_midge_core::failpoints::fail_point!("midge::compaction::remove_only_prepared");
        }
        let edit = self
            .intents
            .pending
            .remove(&id)
            .ok_or_else(|| invalid("unselected publication"))?;
        for input in edit.inputs {
            let old = self
                .live
                .tables
                .remove(&input)
                .ok_or_else(|| invalid("missing input"))?;
            self.live.retired.insert(input, old.table);
        }
        for table in edit.outputs {
            self.live.tables.insert(
                table.id().table,
                Placement {
                    level: edit.level,
                    table,
                },
            );
        }
        if let Some(through_sequence) = edit.through {
            self.live
                .frontiers
                .set_validated(edit.family, FamilyFrontier::Live { through_sequence });
        }
        if remove_only {
            cntryl_midge_core::failpoints::fail_point!("midge::compaction::remove_only_staged");
        }
        Ok(())
    }

    pub(super) fn retire_family(&mut self, family: u32) {
        self.live.tables.retain(|id, placement| {
            if placement.table.id().family != family {
                return true;
            }
            self.live.retired.insert(*id, placement.table.clone());
            false
        });
        self.intents.pending.retain(|_, edit| {
            if edit.family != family {
                return true;
            }
            for table in &edit.outputs {
                self.live.retired.insert(table.id().table, table.clone());
            }
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_drop_only_unowned_residue_when_retired_entries_exceed_the_limit() {
        // Arrange: entry 0 still waits for its deletion. Entry 9 is deleted.
        let id = |index: usize| {
            let mut id = [1; 16];
            id[..8].copy_from_slice(&(index as u64).to_be_bytes());
            id
        };
        let (_, mut catalog, _) = super::super::Genesis {
            database: [1; 16],
            owner: [2; 16],
            epoch: 1,
            publication: [3; 16],
            sequence_limit: 16,
            segment_limit: 4,
        }
        .prepare()
        .unwrap();
        let table = crate::selection::table::unverified_for_test([4; 16]);
        for index in 0..RESIDUE_ENTRIES + 3 {
            catalog.live.retired.insert(id(index), table.clone());
        }

        // Act
        let prunable = catalog.prunable(&BTreeSet::from([id(9)]), |entry| entry == id(0));
        catalog.prune_retired(&prunable);

        // Assert
        assert_eq!(prunable, [id(1), id(2), id(3), id(9)]);
        assert!(catalog.retired(id(0)));
    }
}
