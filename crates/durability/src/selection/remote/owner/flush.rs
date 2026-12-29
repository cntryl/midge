//! Build and upload on the flush worker. Only the control worker can turn
//! the verified generation into a selected table.
use super::{
    tables::TableHandle, Arc, CacheOwner, CloudSelection, Command, Fs, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, Writer,
};
use crate::selection::{
    invalid,
    local::TableFactory,
    table::{FrozenFlush, TableId, VerifiedTable},
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::{codec::CompressionPolicy, common::DeadlineScope, io::FsPath};
use cntryl_midge_storage::hybrid::backend::FlushStaging;
use cntryl_midge_table::memtable::SkipListMemtable;

pub struct CloudFlush {
    pub installed: Arc<CloudSelection>,
    pub fs: Arc<dyn Fs>,
    pub family: u32,
    pub through: u64,
    pub memtable: Arc<SkipListMemtable>,
    pub page_bytes: usize,
    pub compression: CompressionPolicy,
}

#[derive(Clone)]
pub struct CloudFlushHandle {
    control: TableHandle,
    storage: Option<cntryl_midge_storage::LocalStorageBudget>,
    scope: Option<DeadlineScope>,
    earlier: Vec<Arc<SkipListMemtable>>,
}

pub(super) struct Staged {
    installed: Arc<CloudSelection>,
    proofs: Vec<FrozenFlush<'static>>,
    deadline: OperationDeadline,
    _charge: ResourceReservation,
}

pub(super) type Receipt = (Arc<CloudSelection>, TableId);

/// A build can leave private bytes even if it fails before verification.
/// Release their reservation only after confirming the path is gone.
struct ScratchCharge<'a> {
    fs: &'a dyn Fs,
    candidate: Option<TableId>,
    reservation: Option<FlushStaging>,
}

impl Drop for ScratchCharge<'_> {
    fn drop(&mut self) {
        let (Some(id), Some(reservation)) = (self.candidate, self.reservation.as_mut()) else {
            return;
        };
        if !matches!(self.fs.exists(&FsPath::new(id.name())), Ok(false)) {
            reservation.retain();
        }
    }
}

impl CacheOwner {
    /// A flush worker can submit a proof without prolonging the owner's life.
    #[must_use]
    pub fn flush_handle(&self) -> CloudFlushHandle {
        CloudFlushHandle {
            control: self.table_handle(),
            storage: self.storage_budget(),
            scope: None,
            earlier: Vec::new(),
        }
    }
}

impl CloudFlushHandle {
    /// Recovery uploads remain owned by the startup worker until it joins
    /// them. A cancelled open cannot submit a new edit after staging.
    #[must_use]
    pub fn for_recovery(
        mut self,
        scope: Option<DeadlineScope>,
        earlier: Vec<Arc<SkipListMemtable>>,
    ) -> Self {
        self.scope = scope;
        self.earlier = earlier;
        self
    }

    #[must_use]
    pub fn output_count(&self) -> usize {
        self.earlier.len() + 1
    }

    /// Build a frozen output and await its exact selected receipt. Call on a
    /// flush worker after draining logged transactions through the frozen cut.
    ///
    /// # Errors
    /// Refuses pressure, stale selections, incomplete WAL coverage, or an
    /// unverified upload. A missing publication receipt requires recovery.
    pub fn publish(
        &self,
        task: CloudFlush,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Arc<CloudSelection>, TableId)> {
        self.publish_observed(task, memory, deadline, || {})
    }

    /// Signal the transition from building verified remote objects to
    /// publishing their immutable proofs through the control worker.
    ///
    /// # Errors
    /// Propagates the same staging and publication failures as [`Self::publish`].
    pub fn publish_observed(
        &self,
        task: CloudFlush,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        on_staged: impl FnOnce(),
    ) -> MidgeResult<(Arc<CloudSelection>, TableId)> {
        self.control.check(&task.installed, &task.fs, deadline)?;
        if task.installed.catalog().family_frontier(task.family)? >= task.through {
            return Err(MidgeError::WriteConflict("stale cloud flush cut".into()));
        }
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_publication");
        let staged = task.stage(self, memory, deadline)?;
        on_staged();
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_manifest_persist");
        if let Some(scope) = &self.scope {
            scope.check("recovery checkpoint publication")?;
        }
        let receipt = self
            .control
            .submit(deadline, |reply| Command::Flush(Box::new(staged), reply))?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::flush_worker::after_control_metadata_publication"
        );
        Ok(receipt)
    }
}

impl CloudFlush {
    fn stage(
        self,
        owner: &CloudFlushHandle,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Staged> {
        let factory = TableFactory::bind(
            self.fs.clone(),
            self.installed.catalog(),
            self.installed.root().database,
            self.family,
            self.page_bytes,
            self.compression.clone(),
        )?;
        let count = owner.output_count();
        let proof_bytes = size_of::<FrozenFlush<'_>>() + 2 * size_of::<VerifiedTable>();
        let mut charge = memory.reserve(count.saturating_mul(proof_bytes), "cloud flush proofs")?;
        let mut proofs = Vec::with_capacity(count);
        for source in owner.earlier.iter().chain(std::iter::once(&self.memtable)) {
            let proof = self.stage_part(&factory, source, memory, owner, deadline)?;
            let pins = proof.verified().remote_pin_bytes().saturating_mul(2);
            charge.resize(charge.bytes().saturating_add(pins), "cloud flush proofs")?;
            proofs.push(proof);
        }
        Ok(Staged {
            installed: self.installed,
            proofs,
            deadline: *deadline,
            _charge: charge,
        })
    }

    fn stage_part(
        &self,
        factory: &TableFactory<'_>,
        source: &Arc<SkipListMemtable>,
        memory: &ResourceBudget,
        owner: &CloudFlushHandle,
        deadline: &OperationDeadline,
    ) -> MidgeResult<FrozenFlush<'static>> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush staging expired".into()));
        }
        let reservation = owner
            .storage
            .as_ref()
            .map(|budget| {
                let bytes = cntryl_midge_table::memtable::size_bound::flush_staging_bytes(
                    source.encoded_size_upper_bound(),
                );
                budget.reserve_flush_staging(bytes)
            })
            .transpose()?;
        let mut scratch = ScratchCharge {
            fs: self.fs.as_ref(),
            candidate: None,
            reservation,
        };
        let flush = factory.flush_observed(source, self.through, memory, |id| {
            scratch.candidate = Some(id);
        })?;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_sst_finalization");
        let candidate = flush.verified().clone();
        let proof = flush.upload(
            source.clone(),
            self.fs.clone(),
            self.installed.stores.sst.clone(),
            deadline,
        );
        // Upload may have raced replacement or a lost cache lease. Remove only
        // this worker's exact local bytes, leaving remote objects untouched.
        if owner
            .control
            .discard_staging(&self.fs, &self.installed, &candidate)
            .is_ok()
        {
            scratch.candidate = None;
        }
        drop(scratch);
        let proof = proof?;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_cloud_sst_upload");
        Ok(proof)
    }
}

impl Writer {
    pub(super) fn publish_flush(
        &mut self,
        staged: Staged,
        timeout: OperationDeadline,
    ) -> MidgeResult<Receipt> {
        let deadline = timeout.earlier(staged.deadline);
        let last = staged.proofs.last().ok_or_else(|| invalid("empty flush"))?;
        let id = last.id();
        let through = last.through();
        let outputs: Vec<_> = staged
            .proofs
            .iter()
            .map(|part| part.verified().clone())
            .collect();
        // Only the WAL walk and the private family pin can prove the logged
        // subset. Unlogged writes and grant gaps may exceed the shared tip.
        let selected = self.publish_table_edit(
            &staged.installed,
            &deadline,
            |writer, intent| writer.prepare_flush_parts(intent, staged.proofs, &deadline),
            |selected| {
                if selected.catalog().family_frontier(id.family)? != through {
                    return Err(invalid("cloud flush receipt mismatch"));
                }
                for output in &outputs {
                    if selected.catalog().live_table(output.id())? != output {
                        return Err(invalid("cloud flush output generation mismatch"));
                    }
                }
                Ok(())
            },
        )?;
        Ok((selected, id))
    }
}
