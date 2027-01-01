use super::{
    invalid, remaining, CheckedFlush, Identity, Journal, MidgeResult, OperationDeadline, Root,
};
use crate::selection::local::journal::successor;
use crate::selection::table::{BuiltFlush, DurableTable, VerifiedTable};

/// Operations admitted on the writer's selected local catalog.
pub enum CatalogEdit {
    CreateFamily(String),
    DropFamily(u32),
    /// Keep the exact frozen source alive until the worker proves that it
    /// covers the selected WAL. One ROOT replacement selects the table, its
    /// frontier and the WAL that the table makes redundant.
    Flush {
        built: BuiltFlush,
        through: u64,
    },
    Compact {
        inputs: Vec<Identity>,
        level: u32,
        outputs: Vec<VerifiedTable>,
    },
    Promote {
        inputs: Vec<Identity>,
        family: u32,
        level: u32,
    },
    RetireCovered,
}

/// What the submitting thread already established.
#[derive(Clone, Copy)]
pub(super) struct Proofs<'a> {
    pub flush: Option<&'a CheckedFlush>,
    pub outputs: &'a [DurableTable],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogOutcome {
    Created(u32),
    Published,
    /// Last segment covered by the retirement anchor. No file was removed.
    Retired(u64),
}

impl CatalogEdit {
    // A WAL barrier or rotation must not invalidate a completed table build.
    // The worker still constructs the successor from its *current* root and
    // verifies flush coverage against the entire newly selected history.
    pub(super) fn matches_selection(&self, old: &Root, current: &Root) -> bool {
        if old == current {
            return true;
        }
        if !matches!(
            self,
            CatalogEdit::Flush { .. } | CatalogEdit::Compact { .. } | CatalogEdit::Promote { .. }
        ) || old.generation >= current.generation
            || old.database != current.database
            || old.owner != current.owner
            || old.epoch != current.epoch
            || old.manifest != current.manifest
            || old.intents != current.intents
            || old.retired != current.retired
            || old.anchor_sequence != current.anchor_sequence
            || old.anchor != current.anchor
            || old.sequence_limit > current.sequence_limit
            || old.segment_limit > current.segment_limit
        {
            return false;
        }
        let (Some(before), Some(after)) = (old.active, current.active) else {
            return false;
        };
        if before.segment == after.segment {
            old.wal == current.wal && (before == after || before.end < after.end)
        } else {
            before.segment < after.segment && old.wal != current.wal
        }
    }
    // Flush verification must cover every transaction through its cut.
    pub(super) fn allows_suffix(&self, first_sequence: u64) -> bool {
        match self {
            Self::Flush { through, .. } => *through < first_sequence,
            // Replacing immutable tables leaves the flush frontier intact.
            Self::Compact { .. } | Self::Promote { .. } => true,
            _ => false,
        }
    }

    pub(super) fn retained_bytes(&self) -> usize {
        match self {
            Self::CreateFamily(name) => name.capacity(),
            Self::Promote { inputs, .. } => inputs.capacity().saturating_mul(size_of::<Identity>()),
            Self::Compact {
                inputs, outputs, ..
            } => inputs
                .capacity()
                .saturating_mul(size_of::<Identity>())
                .saturating_add(
                    outputs
                        .capacity()
                        .saturating_mul(size_of::<VerifiedTable>()),
                ),
            // Frozen memtables retain their existing reservations.
            _ => 0,
        }
    }

    pub(super) fn apply(
        self,
        journal: &mut Journal,
        id: Identity,
        deadline: OperationDeadline,
        proofs: Proofs<'_>,
        operation: Option<&crate::metadata::accounting::Operation>,
    ) -> MidgeResult<CatalogOutcome> {
        remaining(deadline)?;
        let Proofs {
            flush,
            outputs: proven,
        } = proofs;
        match self {
            Self::CreateFamily(name) => {
                return journal
                    .create_family(&name, id)
                    .map(CatalogOutcome::Created);
            }
            Self::DropFamily(family) => journal.drop_family(family, id)?,
            Self::Flush { built, through } => {
                let proof = flush.ok_or_else(|| invalid("missing local flush proof"))?;
                if proof.table != *built.table() || proof.check.through != through {
                    return Err(invalid("flush proof does not match its edit"));
                }
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::intent::inject_no_space_on_save",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "flush intent".into()
                    ))
                );
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::manifest::inject_no_space_on_add_sst_edit",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "failpoint: no space for flush publication".into()
                    ))
                );
                let candidate = successor(&journal.selector.selected, id)?;
                journal.publish_flush(
                    candidate,
                    through,
                    proof.table.clone(),
                    &proof.retirement,
                    proven,
                    operation,
                )?;
            }
            Self::Compact {
                inputs,
                level,
                outputs,
            } => {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::intent::inject_no_space_on_save",
                    |_| Err(super::MidgeError::NoSpace(
                        "compaction intent admission failed".into()
                    ))
                );
                let remove_only = outputs.is_empty();
                let candidate = successor(&journal.selector.selected, id)?;
                journal.publish_compaction(candidate, inputs, level, outputs, proven, operation)?;
                if remove_only {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::compaction::remove_only_committed"
                    );
                }
            }
            Self::Promote {
                inputs,
                family,
                level,
            } => {
                let candidate = successor(&journal.selector.selected, id)?;
                journal.publish_catalog(candidate, None, &[], operation, |catalog| {
                    catalog.promote(&inputs, family, level)
                })?;
            }
            Self::RetireCovered => {
                return journal.retire_covered(id).map(CatalogOutcome::Retired);
            }
        }
        Ok(CatalogOutcome::Published)
    }
}
