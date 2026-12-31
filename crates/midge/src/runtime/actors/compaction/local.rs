//! The compute worker reads only the pinned selection. The publication
//! worker submits the verified candidates to the live journal owner.
use super::{
    publication::{CompactionPublicationToken, CompactionPublishCompletion, SelectedReceipt},
    Arc, CompressionPolicy, MidgeError, MidgeResult, OperationDeadline, PreparedCompactionOutput,
    RuntimeState,
};
use cntryl_midge_core::{
    common::{resource_budget::ResourceBudget, write_rate::BackgroundWriteLimiter},
    io::Fs,
};
use cntryl_midge_durability::{
    metadata::intent::FileMeta,
    selection::{
        local::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, TableFactory},
        remote::{CloudCompactionHandle, CloudSelection, CompactionPartitions},
        table::{DurableTable, VerifiedTable},
        Identity,
    },
};

#[cfg(test)]
mod tests;

enum Inputs {
    Local(Arc<LocalSelection>),
    Cloud {
        handle: CloudCompactionHandle,
        installed: Arc<CloudSelection>,
        staging: Arc<dyn Fs>,
    },
}

pub(super) struct Compute {
    inputs: Inputs,
    compression: CompressionPolicy,
    limiter: Option<Arc<BackgroundWriteLimiter>>,
    pub(super) scratch: Option<Arc<CloudStaging>>,
}

/// One job can have several verified partitions awaiting a single catalog
/// edit. The last owner may release the charge only after confirmed cleanup.
pub(crate) struct CloudStaging {
    fs: Arc<dyn Fs>,
    // Includes a writer that may have failed before producing a proof.
    resident: parking_lot::Mutex<Vec<cntryl_midge_durability::selection::table::TableId>>,
    previous: parking_lot::Mutex<Option<VerifiedTable>>,
    partitions: parking_lot::Mutex<CompactionPartitions>,
    budget: cntryl_midge_storage::LocalStorageBudget,
    reservation: parking_lot::Mutex<Option<cntryl_midge_storage::CompactionStaging>>,
}

impl CloudStaging {
    pub(super) fn capacity(&self) -> u64 {
        self.budget.budget_snapshot().max_local_bytes
    }

    pub(super) fn completed(&self, output: &VerifiedTable) {
        *self.previous.lock() = Some(output.clone());
    }

    pub(super) fn take_partitions(&self) -> CompactionPartitions {
        std::mem::take(&mut *self.partitions.lock())
    }

    pub(super) fn reserve(&self, total: u64) -> MidgeResult<()> {
        let mut slot = self.reservation.lock();
        if let Some(token) = slot.as_mut() {
            token.grow(total)
        } else {
            *slot = Some(self.budget.reserve_compaction_staging(total)?);
            Ok(())
        }
    }

    pub(super) fn cleaned(&self) {
        if self.resident.lock().iter().all(|id| {
            matches!(
                self.fs
                    .exists(&cntryl_midge_core::io::FsPath::new(id.name())),
                Ok(false)
            )
        }) {
            self.reservation.lock().take();
        }
    }
}

impl Drop for CloudStaging {
    fn drop(&mut self) {
        if let Some(token) = self.reservation.get_mut() {
            token.retain();
        }
    }
}

impl Compute {
    // Only the compute worker can know that a failed merge never reached
    // publication. Drop the registry lock before conditional provider I/O.
    pub(super) fn failed(&self, deadline: Option<OperationDeadline>) {
        if let (Inputs::Cloud { installed, .. }, Some(scratch)) = (&self.inputs, &self.scratch) {
            scratch
                .take_partitions()
                .discard_unsubmitted(installed, &Self::deadline(deadline));
            scratch.cleaned();
        }
    }

    fn deadline(deadline: Option<OperationDeadline>) -> OperationDeadline {
        deadline.unwrap_or_else(|| {
            OperationDeadline::from_budget(cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT)
        })
    }

    // A second writer needs the space used by the previous partition.
    // The final partition stays local until the publication worker runs.
    pub(super) fn make_room(
        &self,
        scratch: &CloudStaging,
        budget: &ResourceBudget,
        deadline: Option<OperationDeadline>,
    ) -> MidgeResult<()> {
        let Some(output) = scratch.previous.lock().take() else {
            return Ok(());
        };
        let deadline = Self::deadline(deadline);
        let Inputs::Cloud {
            handle,
            installed,
            staging,
        } = &self.inputs
        else {
            return Err(MidgeError::Fenced("local job used cloud staging".into()));
        };
        scratch
            .partitions
            .lock()
            .spill(handle, installed, staging, &output, budget, &deadline)?;
        scratch.resident.lock().retain(|id| *id != output.id());
        Ok(())
    }

    pub(super) fn capture(
        state: &RuntimeState,
        compression: &CompressionPolicy,
    ) -> MidgeResult<Self> {
        let mut scratch = None;
        let inputs = if let Some(owner) = state.wal.cloud_owner() {
            let installed = state.cloud_selection()?;
            owner.check(&state.fs, state.writer_epoch)?;
            if installed.writer_epoch() != state.writer_epoch {
                return Err(MidgeError::Fenced("foreign cloud compaction inputs".into()));
            }
            scratch = owner.storage_budget().map(|budget| {
                Arc::new(CloudStaging {
                    fs: state.fs.clone(),
                    resident: parking_lot::Mutex::default(),
                    previous: parking_lot::Mutex::default(),
                    partitions: parking_lot::Mutex::default(),
                    budget,
                    reservation: parking_lot::Mutex::new(None),
                })
            });
            Inputs::Cloud {
                handle: owner.compaction_handle(),
                installed: Arc::clone(installed),
                staging: Arc::clone(&state.fs),
            }
        } else {
            let installed = state.local_selection()?;
            if !installed.belongs_to(&state.fs) || installed.root().epoch != state.writer_epoch {
                return Err(MidgeError::Fenced("foreign local compaction inputs".into()));
            }
            Inputs::Local(Arc::clone(installed))
        };
        Ok(Self {
            inputs,
            compression: compression.clone(),
            limiter: state.write_pressure.admission.limiter(),
            scratch,
        })
    }

    pub(super) fn factory(
        &self,
        family: u32,
        deadline: Option<OperationDeadline>,
    ) -> MidgeResult<TableFactory<'_>> {
        let compression = self.compression.clone();
        match &self.inputs {
            Inputs::Local(installed) => TableFactory::from_selection(
                installed,
                family,
                crate::config::SST_BLOCK_SIZE,
                compression,
            ),
            Inputs::Cloud {
                installed, staging, ..
            } => TableFactory::from_cloud_selection(
                installed,
                Arc::clone(staging),
                family,
                crate::config::SST_BLOCK_SIZE,
                compression,
                deadline.unwrap_or_else(OperationDeadline::unbounded),
            )
            .map(|factory| match &self.scratch {
                Some(scratch) => {
                    let scratch = scratch.clone();
                    factory.observe_candidates(move |id| scratch.resident.lock().push(id))
                }
                None => factory,
            }),
        }
        .map(|factory| factory.with_write_limiter(self.limiter.clone()))
    }
}

pub(super) fn verify(
    factory: &TableFactory<'_>,
    name: &str,
    level: u32,
    budget: &ResourceBudget,
) -> MidgeResult<PreparedCompactionOutput> {
    let (table, bounds) = factory.verify_output_with_properties(name, budget.clone())?;
    Ok(PreparedCompactionOutput {
        scratch: None,
        metadata: FileMeta {
            name: name.to_owned(),
            level,
            size_bytes: bounds.file_bytes,
            content_crc32c: None,
            cf_id: table.id().family,
            smallest_key: Some(bounds.lower.to_vec()),
            largest_key: Some(bounds.upper.to_vec()),
            smallest_seq: Some(bounds.min_sequence),
            largest_seq: Some(bounds.max_sequence),
            key_bounds_complete: true,
            earliest_expiration_millis: bounds.earliest_expiry,
        },
        local: Some(table),
    })
}

pub(crate) struct LocalPublication {
    pub token: CompactionPublicationToken,
    pub installed: Arc<LocalSelection>,
    pub catalog: CatalogHandle,
    pub outputs: Vec<VerifiedTable>,
    pub deadline: OperationDeadline,
}

impl PreparedCompactionOutput {
    /// Only for a joined compute job that was refused before it could submit
    /// any catalog command. The actor's proofs are the sole deletion source.
    pub(crate) fn discard_unsubmitted(
        state: &RuntimeState,
        outputs: &super::PreparedOutputsByName,
        deadline: OperationDeadline,
    ) {
        for (name, output) in outputs {
            let Some(table) = &output.local else { return };
            if deadline.is_expired() || table.id().name() != *name {
                return;
            }
            if output
                .scratch
                .as_ref()
                .is_some_and(|scratch| !scratch.resident.lock().contains(&table.id()))
            {
                continue;
            }
            let result = if let Some(owner) = state.wal.cloud_owner() {
                state
                    .cloud_selection()
                    .and_then(|installed| owner.discard_staging(&state.fs, installed, table))
            } else {
                state
                    .wal
                    .local_catalog()
                    .and_then(|catalog| catalog.discard_candidate(table, deadline.remaining()))
            };
            if let Err(error) = result {
                tracing::warn!(name, %error, "retaining unconfirmed compaction scratch");
                return;
            }
        }
        if let Some(scratch) = outputs.values().find_map(|output| output.scratch.as_ref()) {
            scratch.cleaned();
        }
    }
}

impl LocalPublication {
    pub(super) fn run(self) -> CompactionPublishCompletion {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.execute()))
            .unwrap_or_else(|_| {
                Err(MidgeError::OutcomeUnknown(
                    "local compaction panicked".into(),
                ))
            });
        CompactionPublishCompletion::selected(
            self.token,
            result.map(|(cut, pins)| SelectedReceipt::Local(Arc::new(cut), pins)),
        )
    }

    fn execute(&self) -> MidgeResult<(LocalSelection, Vec<DurableTable>)> {
        let root = self.installed.root();
        let catalog = self.installed.catalog();
        catalog.validate_root(root)?;
        let token = &self.token;
        let inputs: Vec<_> = catalog
            .tables()
            .map(|(_, table)| table.id())
            .filter(|id| {
                id.family == token.cf_id && token.input_ssts.binary_search(&id.name()).is_ok()
            })
            .map(|id| id.table)
            .collect();
        if root.epoch != token.writer_epoch
            || inputs.is_empty()
            || inputs.len() != token.input_ssts.len()
            || (token.is_promotion() && !self.outputs.is_empty())
            || (!token.is_promotion() && self.outputs.len() != token.output_ssts.len())
            || self.outputs.iter().any(|table| {
                let id = table.id();
                id.family != token.cf_id
                    || id.database != root.database
                    || token.output_ssts.binary_search(&id.name()).is_err()
            })
        {
            return Err(MidgeError::Fenced("stale local compaction identity".into()));
        }
        if token.is_promotion() {
            return self.promote(&inputs).map(|cut| (cut, Vec::new()));
        }
        cntryl_midge_core::failpoints::fail_point!(
            "slice6::after_compaction_update_before_manifest_persist"
        );
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let (prepared, pins) = self.prepare(intent, &inputs).inspect_err(|error| {
            // A refusal may leave physical candidates. Only the same live
            // journal can prove they never acquired a publication reference.
            if matches!(
                error,
                MidgeError::NoSpace(_) | MidgeError::Busy(_) | MidgeError::ResourceLimit(_)
            ) {
                for candidate in &self.outputs {
                    let _ = self
                        .catalog
                        .discard_candidate(candidate, self.deadline.remaining());
                }
            }
        })?;
        self.commit(intent, prepared, &inputs)
            .map(|cut| (cut, pins))
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "prepared local compaction requires reconciliation: {error}"
                ))
            })
    }

    fn prepare(
        &self,
        intent: Identity,
        inputs: &[Identity],
    ) -> MidgeResult<(CatalogOutcome, Vec<DurableTable>)> {
        let pins = self.catalog.make_durable(&self.outputs)?;
        let prepared = self.catalog.publish_proven(
            self.installed.root(),
            intent,
            CatalogEdit::PrepareCompaction {
                inputs: inputs.to_vec(),
                level: self.token.target_level,
                outputs: self.outputs.clone(),
            },
            &pins,
            self.deadline.remaining(),
            None,
        )?;
        Ok((prepared, pins))
    }

    fn promote(&self, inputs: &[Identity]) -> MidgeResult<LocalSelection> {
        let family = self.token.cf_id;
        let level = self.token.target_level;
        let id = *uuid::Uuid::new_v4().as_bytes();
        cntryl_midge_core::failpoints::fail_point!(
            "slice7::after_compaction_output_durable_before_manifest_publish"
        );
        cntryl_midge_core::failpoints::fail_point!(
            "midge::manifest::inject_no_space_on_move_edit",
            |_| Err(MidgeError::NoSpace(
                "promotion metadata write failed".into()
            ))
        );
        let result = self.catalog.publish(
            self.installed.root(),
            id,
            CatalogEdit::Promote {
                inputs: inputs.to_vec(),
                family,
                level,
            },
            self.deadline.remaining(),
        )?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::compaction::lose_promotion_receipt",
            |_| Err(MidgeError::OutcomeUnknown("promotion receipt lost".into()))
        );
        self.catalog
            .selected(self.deadline.remaining())
            .and_then(|selected| {
                if result != CatalogOutcome::Published || selected.root().manifest.id != id {
                    return Err(MidgeError::Fenced("stale local promotion receipt".into()));
                }
                selected.catalog().verify_promotion(
                    self.installed.catalog(),
                    inputs,
                    family,
                    level,
                )?;
                Ok(selected)
            })
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!("missing local promotion receipt: {error}"))
            })
    }

    fn commit(
        &self,
        intent: Identity,
        prepared: CatalogOutcome,
        inputs: &[Identity],
    ) -> MidgeResult<LocalSelection> {
        let pending = self.catalog.selected(self.deadline.remaining())?;
        if prepared != CatalogOutcome::Published
            || pending.root().manifest.id != intent
            || pending.root().intents.id != intent
            || !pending.catalog().pending(intent)
        {
            return Err(MidgeError::Fenced("local compaction intent changed".into()));
        }
        cntryl_midge_core::failpoints::fail_point!(
            "slice7::after_compaction_output_durable_before_manifest_publish"
        );
        let publication = *uuid::Uuid::new_v4().as_bytes();
        let committed = self.catalog.publish(
            pending.root(),
            publication,
            CatalogEdit::CommitIntent(intent),
            self.deadline.remaining(),
        )?;
        drop(pending);
        let selected = self.catalog.selected(self.deadline.remaining())?;
        let catalog = selected.catalog();
        let family = self.token.cf_id;
        if committed != CatalogOutcome::Published
            || selected.root().manifest.id != publication
            || selected.root().intents.id != publication
            || catalog.pending(intent)
            || catalog.family_frontier(family)?
                != self.installed.catalog().family_frontier(family)?
            || !inputs.iter().all(|input| catalog.retired(*input))
            || self.outputs.iter().any(|output| {
                !catalog
                    .tables()
                    .any(|(level, table)| level == self.token.target_level && output == table)
            })
        {
            return Err(MidgeError::Fenced(
                "local compaction receipt changed".into(),
            ));
        }
        Ok(selected)
    }
}
