//! Stage immutable V12 replacements without holding writer authority. The
//! ordered owner rechecks the catalog before retiring any selected inputs.
use super::{
    tables::{discard_unpublished, TableHandle, Turn},
    Arc, CacheOwner, CloudSelection, Command, Fs, Identity, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, Writer,
};
use crate::selection::{invalid, table::VerifiedTable};
use cntryl_midge_core::common::resource_budget::ResourceReservation;

mod partitions;
pub use partitions::CompactionPartitions;

pub struct CloudCompaction {
    pub installed: Arc<CloudSelection>,
    pub fs: Arc<dyn Fs>,
    pub family: u32,
    pub inputs: Vec<String>,
    pub level: u32,
    pub promote: bool,
    pub outputs: Vec<VerifiedTable>,
}

#[derive(Clone)]
pub struct CloudCompactionHandle {
    control: TableHandle,
}

pub(super) struct Staged {
    installed: Arc<CloudSelection>,
    family: u32,
    inputs: Vec<Identity>,
    level: u32,
    promote: bool,
    outputs: Vec<VerifiedTable>,
    deadline: OperationDeadline,
    _charge: ResourceReservation,
}

impl CacheOwner {
    /// Remove a rejected job's private staging file without a provider delete.
    ///
    /// # Errors
    /// Refuses mismatched cache ownership, selected identities and changed bytes.
    pub fn discard_staging(
        &self,
        fs: &Arc<dyn Fs>,
        installed: &CloudSelection,
        candidate: &VerifiedTable,
    ) -> MidgeResult<()> {
        self.compaction_handle()
            .discard_staging(fs, installed, candidate)
    }

    /// Submit immutable replacements without retaining the control worker.
    #[must_use]
    pub fn compaction_handle(&self) -> CloudCompactionHandle {
        CloudCompactionHandle {
            control: self.table_handle(),
        }
    }
}

impl CloudCompactionHandle {
    /// Clean only the private bytes that matched the original candidate.
    ///
    /// # Errors
    /// Refuses a different owner, a referenced table or changed contents.
    pub fn discard_staging(
        &self,
        fs: &Arc<dyn Fs>,
        installed: &CloudSelection,
        candidate: &VerifiedTable,
    ) -> MidgeResult<()> {
        self.control.discard_staging(fs, installed, candidate)
    }

    /// Upload a verified replacement set on the publication worker.
    /// Staging owns cleanup of rejected scratch files until submission.
    ///
    /// # Errors
    /// Refuses unproven replacements, changed input sets, stale catalogs and
    /// unavailable resources. Missing publication receipts require recovery.
    pub fn publish(
        &self,
        task: CloudCompaction,
        partitions: CompactionPartitions,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Arc<CloudSelection>> {
        let mut pending = partitions;
        let installed = task.installed.clone();
        let fs = task.fs.clone();
        let staged = self
            .control
            .check(&installed, &task.fs, deadline)
            .and_then(|()| task.stage(&mut pending, memory, deadline))
            .inspect_err(|_| {
                std::mem::take(&mut pending).discard_unsubmitted(&installed, deadline);
            })?;
        cntryl_midge_core::failpoints::fail_point!(&format!(
            "midge::compaction::output::{}",
            staged.family
        ));
        // The proof's charge covers this copy of the outputs.
        let outputs = staged.outputs.clone();
        let turn = Turn::default();
        let published = self.control.submit(deadline, &turn, |turn, reply| {
            Command::Compact(Box::new(staged), turn, reply)
        });
        if published.is_err() && turn.is_unpublished() {
            discard_unpublished(&installed, &outputs);
            for output in &outputs {
                let _ = installed.catalog().discard_candidate(fs.as_ref(), output);
            }
        }
        published
    }
}

impl CloudCompaction {
    fn replacements(&mut self) -> MidgeResult<Vec<Identity>> {
        let catalog = self.installed.catalog();
        let through = catalog.family_frontier(self.family)?;
        if self.inputs.is_empty() {
            return Err(invalid("cloud compaction lacks inputs"));
        }
        if self.promote && !self.outputs.is_empty() {
            return Err(invalid("promotion cannot create replacements"));
        }
        self.inputs.sort_unstable();
        self.outputs
            .sort_unstable_by_key(|output| output.id().table);
        if self
            .outputs
            .windows(2)
            .any(|pair| pair[0].id().table == pair[1].id().table)
            || self.outputs.iter().any(|output| {
                let id = output.id();
                id.database != self.installed.root().database
                    || id.family != self.family
                    || output.max_sequence > through
                    || catalog.retired(id.table)
            })
        {
            return Err(invalid("foreign or reused cloud compaction output"));
        }
        let mut inputs = Vec::with_capacity(self.inputs.len());
        for (_, live) in catalog.tables() {
            let id = live.id();
            if self
                .outputs
                .binary_search_by_key(&id.table, |output| output.id().table)
                .is_ok()
            {
                return Err(invalid("cloud compaction output already selected"));
            }
            if id.family == self.family && self.inputs.binary_search(&id.name()).is_ok() {
                inputs.push(id.table);
            }
        }
        // Each live identity is visited once. Duplicate, missing, retired
        // and cross-family names all leave at least one unmatched request.
        if inputs.len() != self.inputs.len() {
            return Err(MidgeError::WriteConflict(
                "cloud compaction inputs changed".into(),
            ));
        }
        Ok(inputs)
    }

    fn stage(
        mut self,
        partitions: &mut CompactionPartitions,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Staged> {
        // Keep both the exact receipt evidence and the owner's copy charged
        // through the last control decision, even if the waiter has left.
        let bytes = self
            .inputs
            .len()
            .saturating_mul(size_of::<Identity>())
            .saturating_add(
                self.outputs
                    .capacity()
                    .saturating_mul(size_of::<VerifiedTable>()),
            );
        let mut charge = memory.reserve(bytes.saturating_mul(2), "cloud compaction proof")?;
        let inputs = self.replacements()?;
        let mut uploaded = 0;
        if let Err(error) =
            self.stage_outputs(partitions, memory, deadline, &mut charge, &mut uploaded)
        {
            // These fresh, conditional creates were never submitted to the
            // control owner. Once a command can be in flight, recovery alone
            // can decide whether its outputs are live.
            for output in &self.outputs[..uploaded] {
                output.discard_unsubmitted(&self.installed.stores.sst, deadline);
            }
            // replacements() proved that no live table has one of these
            // identities. A failed job cannot reuse its local scratch.
            for output in &self.outputs {
                let _ = self
                    .installed
                    .catalog()
                    .discard_candidate(self.fs.as_ref(), output);
            }
            return Err(error);
        }
        Ok(Staged {
            installed: self.installed,
            family: self.family,
            inputs,
            level: self.level,
            promote: self.promote,
            outputs: self.outputs,
            deadline: *deadline,
            _charge: charge,
        })
    }

    fn stage_outputs(
        &mut self,
        partitions: &mut CompactionPartitions,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        charge: &mut ResourceReservation,
        uploaded: &mut usize,
    ) -> MidgeResult<()> {
        for output in &mut self.outputs {
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(
                    "cloud compaction staging expired".into(),
                ));
            }
            *output = partitions.bind(&self.installed, &self.fs, output, memory, deadline)?;
            *uploaded += 1;
            charge.resize(
                charge
                    .bytes()
                    .saturating_add(output.remote_pin_bytes().saturating_mul(2)),
                "cloud compaction proof",
            )?;
            cntryl_midge_core::failpoints::fail_point!(
                "midge::compaction::after_remote_partition_verified",
                |_| Err(MidgeError::Io(std::io::Error::other(
                    "partition staging interrupted"
                )))
            );
        }
        partitions.finish()?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::compaction::before_control_submission",
            |_| Err(MidgeError::NoSpace("compaction admission failed".into()))
        );
        Ok(())
    }
}

impl Staged {
    fn verify(&self, selected: &CloudSelection) -> MidgeResult<()> {
        let catalog = selected.catalog();
        if catalog.family_frontier(self.family)?
            != self.installed.catalog().family_frontier(self.family)?
            || !self.inputs.iter().all(|&id| catalog.retired(id))
        {
            return Err(invalid("cloud compaction retirement mismatch"));
        }
        let mut matched = 0;
        for (level, table) in catalog.tables() {
            if let Ok(index) = self
                .outputs
                .binary_search_by_key(&table.id().table, |output| output.id().table)
            {
                if level != self.level || self.outputs[index] != *table {
                    return Err(invalid("cloud compaction generation or level mismatch"));
                }
                matched += 1;
            }
        }
        if matched != self.outputs.len() {
            return Err(invalid("incomplete cloud compaction receipt"));
        }
        Ok(())
    }
}

impl Writer {
    pub(super) fn publish_compaction(
        &mut self,
        staged: &Staged,
        timeout: OperationDeadline,
    ) -> MidgeResult<Arc<CloudSelection>> {
        let deadline = timeout.earlier(staged.deadline);
        if staged.promote {
            self.check_table_edit(&staged.installed, &deadline)?;
            let id = *uuid::Uuid::new_v4().as_bytes();
            if let Err(error) = self.edit_catalog(id, &deadline, |catalog| {
                catalog.promote(&staged.inputs, staged.family, staged.level)
            }) {
                return Err(if self.fenced {
                    self.unresolved_table_edit(&error)
                } else {
                    error
                });
            }
            return self.table_receipt(id, |selected| {
                selected.catalog().verify_promotion(
                    staged.installed.catalog(),
                    &staged.inputs,
                    staged.family,
                    staged.level,
                )
            });
        }
        let store = self.store.clone();
        self.publish_table_edit(
            &staged.installed,
            &deadline,
            None,
            |catalog, id| {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::intent::inject_no_space_on_save",
                    |_| Err(MidgeError::NoSpace("compaction intent write failed".into()))
                );
                let mut outputs = staged.outputs.clone();
                for output in &mut outputs {
                    output.verify_destination(&store.stores.sst, &deadline, &store.edit_memory)?;
                }
                catalog.stage(id, staged.inputs.clone(), staged.level, None, outputs)
            },
            |selected| staged.verify(selected),
        )
    }
}
