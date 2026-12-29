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
    pub task: CloudCompaction,
    pub memory: EngineMemory,
    pub deadline: OperationDeadline,
}

impl CloudPublication {
    pub(super) fn run(self) -> CompactionPublishCompletion {
        let Self {
            token,
            handle,
            mut task,
            memory,
            deadline,
        } = self;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // Builders emit tables in key order. The admitted token orders
            // their names by immutable identity within this database/family.
            task.outputs
                .sort_unstable_by_key(|output| output.id().table);
            if task.installed.writer_epoch() != token.writer_epoch
                || task.family != token.cf_id
                || task.level != token.target_level
                || task.inputs != token.input_ssts
                || !task
                    .outputs
                    .iter()
                    .map(|table| table.id().name())
                    .eq(token.output_ssts.iter().map(String::as_str))
            {
                return Err(MidgeError::Fenced("cloud compaction token changed".into()));
            }
            let installed = Arc::clone(&task.installed);
            let fs = Arc::clone(&task.fs);
            let selected = handle.publish(task, &memory.compaction, &deadline)?;
            let view =
                PreparedCloudView::open(installed, selected, token.cf_id, &fs, &memory, &deadline)
                    .map_err(|error| {
                        MidgeError::OutcomeUnknown(format!(
                            "committed cloud compaction cannot be opened: {error}"
                        ))
                    })?;
            // Only the worker's verified outputs are disposable scratch.
            // Inputs and ambiguous publications remain intact.
            for name in &token.output_ssts {
                let _ = fs.remove_file(&FsPath::new(name));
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
