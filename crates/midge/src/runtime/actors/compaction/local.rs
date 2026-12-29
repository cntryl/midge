//! The compute worker reads only the pinned selection. The publication
//! worker submits the verified candidates to the live journal owner.
use super::{
    publication::{CompactionPublicationToken, CompactionPublishCompletion, SelectedReceipt},
    Arc, CompressionPolicy, MidgeError, MidgeResult, OperationDeadline, PreparedCompactionOutput,
    RuntimeState, SstFactory,
};
use cntryl_midge_core::{common::resource_budget::ResourceBudget, io::Fs};
use cntryl_midge_durability::{
    metadata::intent::FileMeta,
    selection::{
        local::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, TableFactory},
        remote::CloudSelection,
        table::VerifiedTable,
        Identity,
    },
};

#[cfg(test)]
mod tests;

enum Inputs {
    Local(Arc<LocalSelection>),
    Cloud {
        installed: Arc<CloudSelection>,
        staging: Arc<dyn Fs>,
    },
}

pub(super) struct Compute {
    inputs: Inputs,
    compression: CompressionPolicy,
}

impl Compute {
    pub(super) fn capture(
        state: &RuntimeState,
        compression: &CompressionPolicy,
        hybrid: bool,
    ) -> MidgeResult<Option<Self>> {
        if !state.manifest.is_selected() {
            return Ok(None);
        }
        if hybrid {
            return Err(MidgeError::Fenced(
                "mixed compaction storage authorities".into(),
            ));
        }
        let inputs = if let Some(owner) = state.wal.cloud_owner() {
            let installed = state.cloud_selection()?;
            owner.check(&state.fs, state.writer_epoch)?;
            if installed.writer_epoch() != state.writer_epoch {
                return Err(MidgeError::Fenced("foreign cloud compaction inputs".into()));
            }
            Inputs::Cloud {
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
        Ok(Some(Self {
            inputs,
            compression: compression.clone(),
        }))
    }

    pub(super) fn factory(
        &self,
        family: u32,
        deadline: Option<OperationDeadline>,
    ) -> MidgeResult<TableFactory<'_>> {
        let compression = self.compression.clone();
        match &self.inputs {
            Inputs::Local(installed) => {
                TableFactory::from_selection(installed, family, 32 * 1024, compression)
            }
            Inputs::Cloud { installed, staging } => TableFactory::from_cloud_selection(
                installed,
                Arc::clone(staging),
                family,
                32 * 1024,
                compression,
                deadline.unwrap_or_else(OperationDeadline::unbounded),
            ),
        }
    }
}

pub(super) fn verify(
    factory: &TableFactory<'_>,
    name: &str,
    level: u32,
    budget: &ResourceBudget,
) -> MidgeResult<PreparedCompactionOutput> {
    let table = factory.verify_output(name, budget.clone())?;
    let fs = factory.output_fs();
    let reader = table.open_local(fs.as_ref(), budget.clone().into())?;
    let bounds = reader.properties()?;
    Ok(PreparedCompactionOutput {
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
        proof: None,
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
            result.map(|cut| SelectedReceipt::Local(Arc::new(cut))),
        )
    }

    fn execute(&self) -> MidgeResult<LocalSelection> {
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
            || self.outputs.is_empty()
            || self.outputs.len() != token.output_ssts.len()
            || self.outputs.iter().any(|table| {
                let id = table.id();
                id.family != token.cf_id
                    || id.database != root.database
                    || token.output_ssts.binary_search(&id.name()).is_err()
            })
        {
            return Err(MidgeError::Fenced("stale local compaction identity".into()));
        }
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let prepared = self.catalog.publish(
            root,
            intent,
            CatalogEdit::PrepareCompaction {
                inputs: inputs.clone(),
                level: token.target_level,
                outputs: self.outputs.clone(),
            },
            self.deadline.remaining(),
        )?;
        self.commit(intent, prepared, &inputs).map_err(|error| {
            MidgeError::OutcomeUnknown(format!(
                "prepared local compaction requires reconciliation: {error}"
            ))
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
