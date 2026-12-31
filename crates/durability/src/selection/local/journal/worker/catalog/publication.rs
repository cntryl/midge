use super::{
    invalid, remaining, Arc, CheckedFlush, Identity, Journal, MidgeResult, OperationDeadline,
    PendingFlushRetirement, Root,
};
use crate::selection::local::journal::successor;
use crate::selection::table::{DurableTable, TableId, VerifiedTable};
use cntryl_midge_table::memtable::SkipListMemtable;

/// Operations admitted on the writer's selected local catalog.
pub enum CatalogEdit {
    CreateFamily(String),
    DropFamily(u32),
    /// Keep the exact frozen source alive until the worker rechecks the
    /// candidate against it and proves complete coverage of the selected WAL.
    PrepareFlush {
        table: TableId,
        source: Arc<SkipListMemtable>,
        through: u64,
    },
    PrepareCompaction {
        inputs: Vec<Identity>,
        level: u32,
        outputs: Vec<VerifiedTable>,
    },
    Promote {
        inputs: Vec<Identity>,
        family: u32,
        level: u32,
    },
    CommitIntent(Identity),
    RetireCovered,
}

/// What the submitting thread and earlier publications already established.
#[derive(Clone, Copy)]
pub(super) struct Proofs<'a> {
    pub flush: Option<&'a CheckedFlush>,
    pub retirement: Option<&'a PendingFlushRetirement>,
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
            CatalogEdit::PrepareFlush { .. }
                | CatalogEdit::PrepareCompaction { .. }
                | CatalogEdit::Promote { .. }
                | CatalogEdit::CommitIntent(_)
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
    // Prepared intents already exclude overlapping appends at admission.
    pub(super) fn allows_suffix(&self, first_sequence: u64) -> bool {
        match self {
            Self::PrepareFlush { through, .. } => *through < first_sequence,
            // Replacing immutable tables leaves the flush frontier intact.
            Self::PrepareCompaction { .. } | Self::Promote { .. } | Self::CommitIntent(_) => true,
            _ => false,
        }
    }

    pub(super) fn retained_bytes(&self) -> usize {
        match self {
            Self::CreateFamily(name) => name.capacity(),
            Self::Promote { inputs, .. } => inputs.capacity().saturating_mul(size_of::<Identity>()),
            Self::PrepareCompaction {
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
            retirement,
            outputs: proven,
        } = proofs;
        match self {
            Self::CreateFamily(name) => {
                return journal
                    .create_family(&name, id)
                    .map(CatalogOutcome::Created);
            }
            Self::DropFamily(family) => journal.drop_family(family, id)?,
            Self::PrepareFlush { table, through, .. } => {
                let proof = flush.ok_or_else(|| invalid("missing local flush proof"))?;
                if proof.table.id() != table || proof.check.through != through {
                    return Err(invalid("flush proof does not match its edit"));
                }
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::intent::inject_no_space_on_save",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "prepare flush intent".into()
                    ))
                );
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::manifest::inject_no_space_on_add_sst_edit",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "failpoint: no space for flush preparation".into()
                    ))
                );
                let candidate = successor(&journal.selector.selected, id)?;
                journal.prepare_checked_flush(
                    candidate,
                    through,
                    proof.table.clone(),
                    proven,
                    operation,
                )?;
            }
            Self::PrepareCompaction {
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
                let candidate = successor(&journal.selector.selected, id)?;
                journal
                    .prepare_compaction_at(candidate, inputs, level, outputs, proven, operation)?;
            }
            Self::Promote {
                inputs,
                family,
                level,
            } => {
                let candidate = successor(&journal.selector.selected, id)?;
                journal.publish_catalog(candidate, false, None, &[], operation, |catalog| {
                    catalog.promote(&inputs, family, level)
                })?;
            }
            Self::CommitIntent(intent) => {
                let candidate = successor(&journal.selector.selected, id)?;
                let flush = journal.catalog.is_flush(intent);
                if flush {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::flush_worker::inject_no_space_on_commit",
                        |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                            "commit flush intent".into()
                        ))
                    );
                }
                let remove_only = journal.catalog.remove_only(intent);
                journal.publish_catalog(
                    candidate,
                    flush,
                    retirement.map(|pending| &pending.proof),
                    &[],
                    operation,
                    |catalog| catalog.settle(intent),
                )?;
                if remove_only {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::compaction::remove_only_committed"
                    );
                }
            }
            Self::RetireCovered => {
                return journal.retire_covered(id).map(CatalogOutcome::Retired);
            }
        }
        Ok(CatalogOutcome::Published)
    }
}
