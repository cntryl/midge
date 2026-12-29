//! A prepared publication owns its inputs and proposed output identities.
//! The manifest still selects the inputs until the same ROOT update replaces
//! them and removes the intent. Retirement only records ownership for GC.
use super::{
    invalid, BTreeSet, Catalog, FamilyFrontier, Fs, FsError, FsPath, Identity, MidgeResult,
    Placement, Proposal, ReadFs, Root, VerifiedTable,
};
use cntryl_midge_core::io::{Durability, OpenMode, OpenOptions};

impl Catalog {
    pub(in crate::selection) fn pending_count(&self) -> usize {
        self.intents.pending.len()
    }

    pub(in crate::selection) fn next_pending(&self) -> Option<Identity> {
        self.intents.pending.keys().next().copied()
    }

    pub(in crate::selection) fn retained_tables(&self) -> impl Iterator<Item = &VerifiedTable> {
        self.selected_tables().chain(self.live.retired.values())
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

    #[must_use]
    pub fn retired(&self, table: Identity) -> bool {
        self.live.retired.contains_key(&table)
    }

    #[must_use]
    pub fn pending(&self, id: Identity) -> bool {
        self.intents.pending.contains_key(&id)
    }

    pub(super) fn validate_intents(&self, root: &Root) -> MidgeResult<()> {
        let mut outputs = BTreeSet::new();
        let mut locked = BTreeSet::new();
        let mut flushing = BTreeSet::new();
        for (id, edit) in &self.intents.pending {
            if *id == [0; 16] || edit.outputs.is_empty() {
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

    pub(in crate::selection) fn sync_changes(
        &self,
        previous: &Self,
        fs: &dyn Fs,
    ) -> MidgeResult<()> {
        for edit in self
            .intents
            .pending
            .iter()
            .filter(|(id, _)| !previous.pending(**id))
            .map(|(_, edit)| edit)
        {
            for output in &edit.outputs {
                let path = FsPath::new(output.id().name());
                let mut file = fs
                    .open(
                        &path,
                        OpenOptions {
                            mode: OpenMode::ReadWrite,
                            ..OpenOptions::READ_ONLY
                        },
                    )
                    .map_err(FsError::into_midge)?;
                file.sync(Durability::Durable)
                    .map_err(FsError::into_midge)?;
                output.check_contents(fs)?;
            }
        }
        for (id, placement) in &self.live.tables {
            if !previous.live.tables.contains_key(id) {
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
        let family = outputs
            .first()
            .ok_or_else(|| invalid("no publication outputs"))?
            .id()
            .family;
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

    pub(in crate::selection) fn settle(&mut self, id: Identity) -> MidgeResult<()> {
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
