//! Ordered publication consumes these receipts exactly once. Only verified
//! conditional creates can replace a private file in the compute worker.
use super::{
    invalid, Arc, CloudCompactionHandle, CloudSelection, Fs, Identity, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, ResourceReservation, VerifiedTable,
};
use cntryl_midge_storage::cloud::BlockingCloud;
use std::collections::BTreeMap;

#[derive(Default)]
pub struct CompactionPartitions {
    uploaded: BTreeMap<Identity, (VerifiedTable, ResourceReservation)>,
}

impl CompactionPartitions {
    #[must_use]
    pub fn contains(&self, output: &VerifiedTable) -> bool {
        self.uploaded.contains_key(&output.id().table)
    }

    /// Make room for the next partition without publishing any inputs or outputs.
    ///
    /// # Errors
    /// The cache must still own the selected namespace, the remote object must
    /// have a pinned generation and the private bytes must still match.
    pub fn spill(
        &mut self,
        handle: &CloudCompactionHandle,
        installed: &CloudSelection,
        fs: &Arc<dyn Fs>,
        output: &VerifiedTable,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        handle.control.check(installed, fs, deadline)?;
        let id = output.id();
        let catalog = installed.catalog();
        if self.contains(output)
            || id.database != installed.root().database
            || output.max_sequence > catalog.family_frontier(id.family)?
            || catalog.retired(id.table)
            || catalog
                .selected_tables()
                .any(|live| live.id().table == id.table)
        {
            return Err(invalid("foreign or reused cloud partition"));
        }
        let bound = upload(installed, fs, output, memory, deadline)?;
        let result: MidgeResult<_> = (|| {
            let charge = memory.reserve(
                size_of::<(Identity, VerifiedTable, ResourceReservation)>()
                    .saturating_add(bound.remote_pin_bytes()),
                "cloud compaction partition",
            )?;
            handle.control.check_selection(installed, fs)?;
            catalog.discard_candidate(fs.as_ref(), output)?;
            Ok(charge)
        })();
        let charge = result.inspect_err(|_| {
            bound.discard_unsubmitted(&installed.stores.sst, deadline);
        })?;
        self.uploaded.insert(id.table, (bound, charge));
        Ok(())
    }

    /// Only the worker that still owns these unsubmitted receipts can
    /// request deletion. A submitted partition has left this map.
    pub fn discard_unsubmitted(self, installed: &CloudSelection, deadline: &OperationDeadline) {
        for (output, _charge) in self.uploaded.into_values() {
            output.discard_unsubmitted(&installed.stores.sst, deadline);
        }
    }

    pub(super) fn bind(
        &mut self,
        installed: &CloudSelection,
        fs: &Arc<dyn Fs>,
        output: &VerifiedTable,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<VerifiedTable> {
        let Some((bound, _charge)) = self.uploaded.remove(&output.id().table) else {
            return upload(installed, fs, output, memory, deadline);
        };
        let cloud = &installed.stores.sst;
        if !bound.same_content(output) || bound.issued_metadata(cloud).is_none() {
            return Err(invalid("cloud partition receipt changed"));
        }
        // Losing a private generation is a failed candidate, before any
        // intent. It says nothing about the validity of the selected root.
        bound
            .check_remote(&BlockingCloud::new(cloud, deadline))
            .map_err(|error| match error {
                MidgeError::Corruption(reason) => MidgeError::WriteConflict(reason),
                other => other,
            })?;
        Ok(bound)
    }

    pub(super) fn finish(&self) -> MidgeResult<()> {
        if !self.uploaded.is_empty() {
            return Err(invalid("unclaimed cloud compaction partition"));
        }
        Ok(())
    }
}

fn upload(
    installed: &CloudSelection,
    fs: &Arc<dyn Fs>,
    output: &VerifiedTable,
    memory: &ResourceBudget,
    deadline: &OperationDeadline,
) -> MidgeResult<VerifiedTable> {
    let checked = output.id().verify(fs.as_ref(), memory.clone().into())?;
    if checked != *output {
        return Err(invalid("cloud compaction candidate changed"));
    }
    let bound =
        checked.upload_and_bind(fs.clone(), installed.stores.sst.clone(), deadline, memory)?;
    if !bound.same_content(output) {
        return Err(invalid("cloud compaction upload mismatch"));
    }
    Ok(bound)
}
