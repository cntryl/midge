//! The publication worker owns staged files and provider reads. The control
//! writer alone can replace inputs, and the event loop alone installs views.
use super::{
    CompactionPublicationToken, CompactionPublishCompletion, MidgeError, OperationDeadline,
    PreparedCloudView, SelectedReceipt,
};
use crate::runtime::memory::EngineMemory;
use cntryl_midge_core::io::FsPath;
use cntryl_midge_durability::selection::remote::{CloudCompaction, CloudCompactionHandle};
use std::sync::Arc;

pub(crate) struct CloudPublication {
    pub token: CompactionPublicationToken,
    pub handle: CloudCompactionHandle,
    pub scratch: Option<Arc<super::super::local::CloudStaging>>,
    pub task: CloudCompaction,
    pub promotion_source: Option<Arc<crate::runtime::sst_read_view::SstReadView>>,
    pub memory: EngineMemory,
    pub deadline: OperationDeadline,
}

impl CloudPublication {
    pub(super) fn run(self) -> CompactionPublishCompletion {
        let Self {
            token,
            handle,
            scratch,
            mut task,
            promotion_source,
            memory,
            deadline,
        } = self;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // Builders emit tables in key order. The admitted token orders
            // their names by immutable identity within this database/family.
            task.outputs
                .sort_unstable_by_key(|output| output.id().table);
            let valid_outputs = if task.promote {
                task.outputs.is_empty() && token.is_promotion() && promotion_source.is_some()
            } else {
                promotion_source.is_none()
                    && task
                        .outputs
                        .iter()
                        .map(|table| table.id().name())
                        .eq(token.output_ssts.iter().map(String::as_str))
            };
            if task.installed.writer_epoch() != token.writer_epoch
                || task.family != token.cf_id
                || task.level != token.target_level
                || task.inputs != token.input_ssts
                || !valid_outputs
            {
                return Err(MidgeError::Fenced("cloud compaction token changed".into()));
            }
            let installed = Arc::clone(&task.installed);
            let fs = Arc::clone(&task.fs);
            let partitions = scratch
                .as_ref()
                .map(|charge| charge.take_partitions())
                .unwrap_or_default();
            let local: Vec<_> = task
                .outputs
                .iter()
                .filter(|output| !partitions.contains(output))
                .cloned()
                .collect();
            let selected = handle
                .publish(task, partitions, &memory.compaction, &deadline)
                .inspect_err(|_| {
                    // A rejected pre-submission upload may already have cleaned
                    // the candidates. A failed existence check is inconclusive.
                    if let Some(charge) = &scratch {
                        if token
                            .output_ssts
                            .iter()
                            .all(|name| matches!(fs.exists(&FsPath::new(name)), Ok(false)))
                        {
                            charge.cleaned();
                        }
                    }
                })?;
            let view = if let Some(previous) = promotion_source {
                PreparedCloudView::promote(
                    installed.clone(),
                    selected,
                    token.cf_id,
                    &previous,
                    &memory.foreground,
                )
            } else {
                PreparedCloudView::open(
                    installed.clone(),
                    selected,
                    token.cf_id,
                    &fs,
                    &memory,
                    &deadline,
                )
            }
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "committed cloud compaction cannot be opened: {error}"
                ))
            })?;
            // Only the worker's verified outputs are disposable scratch.
            // Inputs and ambiguous publications remain intact.
            if !token.is_promotion() {
                let mut cleaned = true;
                for output in &local {
                    cleaned &= handle.discard_staging(&fs, &installed, output).is_ok();
                }
                if let Some(charge) = scratch.filter(|_| cleaned) {
                    charge.cleaned();
                }
            }
            Ok(SelectedReceipt::Cloud(view))
        }))
        .unwrap_or_else(|_| {
            Err(MidgeError::OutcomeUnknown(
                "cloud compaction interrupted".into(),
            ))
        });
        CompactionPublishCompletion::selected(token, result)
    }
}
