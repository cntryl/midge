//! Build and upload on the flush worker. Only the control worker can turn
//! the verified generation into a selected table.
use super::super::{
    cache::{LocalSegments, PrivateFlushRead},
    history::CheckedWal,
    retirement::Cut,
    ControlStore,
};
use super::{
    tables::{discard_unpublished, TableHandle, Turn},
    Arc, CacheOwner, CloudSelection, Command, Fs, MidgeError, MidgeResult, OperationDeadline,
    ResourceBudget, Writer,
};
use crate::selection::{
    cache_authority::FamilyPin,
    invalid,
    local::TableFactory,
    table::{
        remote::flush_output_limit, FlushRows, FrozenFlush, PartitionedFlush, TableId,
        VerifiedTable,
    },
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::{codec::CompressionPolicy, common::DeadlineScope, io::FsPath};
use cntryl_midge_storage::FlushStaging;
use cntryl_midge_table::memtable::SkipListMemtable;
use std::cell::{Cell, RefCell};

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

struct Staged {
    installed: Arc<CloudSelection>,
    proofs: Vec<FrozenFlush<'static>>,
    deadline: OperationDeadline,
    uploads: Uploads,
}

/// What a flush uploaded so far. A retry builds new outputs, so these are
/// deleted when no edit can select them.
struct Uploads {
    tables: Vec<VerifiedTable>,
    /// Covers every copy of the proofs until the control decision.
    charge: ResourceReservation,
}

impl Uploads {
    fn add(&mut self, table: &VerifiedTable) -> MidgeResult<()> {
        self.tables.push(table.clone());
        let additional = size_of::<VerifiedTable>()
            .saturating_add(table.remote_pin_bytes())
            .saturating_mul(4);
        self.charge.resize(
            self.charge.bytes().saturating_add(additional),
            "cloud flush proofs",
        )
    }
}

pub(super) struct ReadRequest {
    installed: Arc<CloudSelection>,
    family: u32,
    through: u64,
    deadline: OperationDeadline,
}

pub(super) struct Read {
    selected: Arc<CloudSelection>,
    store: ControlStore,
    private: Option<(PrivateFlushRead, Arc<Cut>)>,
    local: LocalSegments,
    pin: FamilyPin,
}

pub(super) struct Checked {
    read: Read,
    wal: CheckedWal,
    through: u64,
    outputs: Vec<VerifiedTable>,
    deadline: OperationDeadline,
    _charge: ResourceReservation,
}

pub(super) type Receipt = (Arc<CloudSelection>, TableId);

/// A build can leave private bytes even if it fails before verification.
/// Release their reservation only after confirming the path is gone.
struct ScratchCharge<'a> {
    fs: &'a dyn Fs,
    candidate: Cell<Option<TableId>>,
    reservation: RefCell<Option<FlushStaging>>,
}

impl Drop for ScratchCharge<'_> {
    fn drop(&mut self) {
        self.retain_candidate();
    }
}

impl ScratchCharge<'_> {
    fn retain_candidate(&self) {
        if let (Some(id), Some(reservation)) = (
            self.candidate.take(),
            self.reservation.borrow_mut().as_mut(),
        ) {
            if !matches!(self.fs.exists(&FsPath::new(id.name())), Ok(false)) {
                reservation.retain();
            }
        }
    }

    fn finish_candidate(&self, removed: bool) {
        if removed {
            self.candidate.set(None);
        } else {
            self.retain_candidate();
            self.reservation.borrow_mut().take();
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

    /// Minimum number of outputs. A frozen source may need several SSTs.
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
        self.publish_observed(task, memory, deadline, || *deadline)
    }

    /// Signal the transition from building verified remote objects to
    /// publishing their immutable proofs through the control worker.
    /// `deadline` bounds staging; `on_staged` returns the deadline for the
    /// coverage check and publication that follow it.
    ///
    /// # Errors
    /// Propagates the same staging and publication failures as [`Self::publish`].
    pub fn publish_observed(
        &self,
        task: CloudFlush,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
        on_staged: impl FnOnce() -> OperationDeadline,
    ) -> MidgeResult<(Arc<CloudSelection>, TableId)> {
        self.control.check(&task.installed, &task.fs, deadline)?;
        if task.installed.catalog().family_frontier(task.family)? >= task.through {
            return Err(MidgeError::WriteConflict("stale cloud flush cut".into()));
        }
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_publication");
        let mut staged = task.stage(self, memory, deadline)?;
        staged.deadline = on_staged();
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_manifest_persist");
        let publication = staged.deadline;
        let installed = staged.installed.clone();
        let outputs = std::mem::take(&mut staged.uploads.tables);
        let checked = self
            .check_staged(staged, memory, &publication)
            .and_then(|checked| {
                if let Some(scope) = &self.scope {
                    scope.check("recovery checkpoint publication")?;
                }
                Ok(checked)
            })
            .inspect_err(|_| discard_unpublished(&installed, &outputs))?;
        let turn = Turn::default();
        let receipt = self
            .control
            .submit(&publication, &turn, |turn, reply| {
                Command::Flush(Box::new(checked), turn, reply)
            })
            .inspect_err(|_| {
                if turn.is_unpublished() {
                    discard_unpublished(&installed, &outputs);
                }
            })?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::flush_worker::after_control_metadata_publication"
        );
        Ok(receipt)
    }

    fn check_staged(
        &self,
        staged: Staged,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Checked> {
        let first = staged
            .proofs
            .first()
            .ok_or_else(|| invalid("empty flush"))?;
        let (family, through) = (first.id().family, first.through());
        loop {
            if let Some(scope) = &self.scope {
                scope.check("recovery checkpoint publication")?;
            }
            let request = ReadRequest {
                installed: staged.installed.clone(),
                family,
                through,
                deadline: *deadline,
            };
            let read = self.control.request(
                deadline,
                |reply| Command::ReadFlush(Box::new(request), reply),
                || MidgeError::Timeout("cloud flush coverage cut unavailable".into()),
            )?;
            if let Some(wal) = staged.check(&read, family, through, memory)? {
                return staged.finish(read, wal, through);
            }
            // Drop the old family pin before asking the coordinator again.
            // The uploaded SSTs are unchanged and can be reused.
        }
    }
}

impl Staged {
    fn check(
        &self,
        read: &Read,
        family: u32,
        through: u64,
        memory: &ResourceBudget,
    ) -> MidgeResult<Option<CheckedWal>> {
        let maxima: Vec<_> = self.proofs.iter().map(FrozenFlush::max_sequence).collect();
        if self
            .proofs
            .iter()
            .any(|part| part.id().family != family || part.through() != through)
            || maxima.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid("inconsistent flush partitions"));
        }
        let io = read.store.io(&self.deadline);
        let catalog = read.selected.catalog();
        let indexes = self
            .proofs
            .iter()
            .map(|part| match FlushRows::new(part) {
                Ok(rows) => Ok(Some(rows)),
                Err(MidgeError::ResourceLimit(_)) => Ok(None),
                Err(error) => Err(error),
            })
            .collect::<MidgeResult<Vec<_>>>()?;
        let covered = |txn, row: &crate::wal::encoding::TxnBatchRecord| {
            let slot = maxima
                .partition_point(|max| *max < row.seq)
                .min(self.proofs.len() - 1);
            match &indexes[slot] {
                Some(rows) => rows.check(catalog, txn, row),
                None => self.proofs[slot].check(catalog, txn, row),
            }
        };
        cntryl_midge_core::failpoints::fail_point!(
            "midge::selection::before_cloud_flush_wal_check"
        );
        // The private check is cheap, and a moved cut discards this attempt.
        let private = read.private.as_ref().map(|(private, _)| {
            private.check(&io, read.selected.root(), catalog, family, through, covered)
        });
        if matches!(private, Some(Ok(false))) {
            return Ok(None);
        }
        let wal = CheckedWal::read(
            &io.wal,
            read.selected.root(),
            catalog,
            through,
            memory,
            |prefix| read.local.open(prefix),
            |txn, row| covered(txn, &row),
        )?;
        // A private refusal is reported only after the shared rows, whose
        // damage outranks a retry.
        private.transpose()?;
        Ok(Some(wal))
    }

    fn finish(self, read: Read, wal: CheckedWal, through: u64) -> MidgeResult<Checked> {
        let count = self.proofs.iter().map(|part| part.tables().count()).sum();
        let mut outputs = Vec::with_capacity(count);
        for part in self.proofs {
            outputs.extend(part.into_tables()?);
        }
        Ok(Checked {
            read,
            wal,
            through,
            outputs,
            deadline: self.deadline,
            _charge: self.uploads.charge,
        })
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
        let mut uploads = Uploads {
            tables: Vec::with_capacity(count),
            charge: memory.reserve(count.saturating_mul(proof_bytes), "cloud flush proofs")?,
        };
        let mut proofs = Vec::with_capacity(count);
        for source in owner.earlier.iter().chain(std::iter::once(&self.memtable)) {
            let proof = self
                .stage_part(&factory, source, memory, owner, deadline, &mut uploads)
                .inspect_err(|_| discard_unpublished(&self.installed, &uploads.tables))?;
            proofs.push(proof);
        }
        Ok(Staged {
            installed: self.installed,
            proofs,
            deadline: *deadline,
            uploads,
        })
    }

    fn stage_part(
        &self,
        factory: &TableFactory<'_>,
        source: &Arc<SkipListMemtable>,
        memory: &ResourceBudget,
        owner: &CloudFlushHandle,
        deadline: &OperationDeadline,
        uploads: &mut Uploads,
    ) -> MidgeResult<FrozenFlush<'static>> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush staging expired".into()));
        }
        let reserve = || {
            owner
                .storage
                .as_ref()
                .map(|budget| {
                    let bytes = cntryl_midge_table::memtable::size_bound::flush_staging_bytes(
                        source.encoded_size_upper_bound(),
                    );
                    budget.reserve_flush_staging(bytes)
                })
                .transpose()
        };
        let scratch = ScratchCharge {
            fs: self.fs.as_ref(),
            candidate: Cell::new(None),
            reservation: RefCell::new(reserve()?),
        };
        let limit = flush_output_limit(&self.installed.stores.sst, memory.limit());
        // The encoded upper bound covers uncompressed rows. Large but
        // compressible memtables may still produce a single upload-safe SST,
        // so only the written output can rule that out.
        let flush = factory.flush_within(source, self.through, memory, limit as u64, |id| {
            scratch.candidate.set(Some(id));
        });
        match flush {
            Ok(Some(flush)) => {
                return self.upload_single(flush, source, &scratch, owner, deadline, uploads);
            }
            Ok(None) => scratch.finish_candidate(false),
            Err(MidgeError::ResourceLimit(_)) if source.encoded_size_upper_bound() > limit => {
                scratch.finish_candidate(false);
            }
            Err(error) => return Err(error),
        }
        let build = PartitionedFlush {
            factory,
            fs: self.fs.as_ref(),
            budget: memory,
            through: self.through,
            limit,
        };
        build.build(
            source.clone(),
            |id| {
                owner.control.check_selection(&self.installed, &self.fs)?;
                let mut reservation = scratch.reservation.borrow_mut();
                if reservation.is_none() {
                    *reservation = reserve()?;
                }
                scratch.candidate.set(Some(id));
                Ok(())
            },
            |table| self.upload_partition(table, &scratch, owner, &build, deadline, uploads),
        )
    }

    fn upload_single(
        &self,
        flush: FrozenFlush<'_>,
        source: &Arc<SkipListMemtable>,
        scratch: &ScratchCharge<'_>,
        owner: &CloudFlushHandle,
        deadline: &OperationDeadline,
        uploads: &mut Uploads,
    ) -> MidgeResult<FrozenFlush<'static>> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_sst_finalization");
        let candidate = flush.verified().clone();
        let proof = flush.upload(
            source.clone(),
            self.fs.as_ref(),
            &self.installed.stores,
            deadline,
        );
        self.discard_staging(&candidate, scratch, owner);
        let proof = proof?;
        uploads.add(proof.verified())?;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_cloud_sst_upload");
        Ok(proof)
    }

    fn upload_partition(
        &self,
        table: VerifiedTable,
        scratch: &ScratchCharge<'_>,
        owner: &CloudFlushHandle,
        build: &PartitionedFlush<'_, '_>,
        deadline: &OperationDeadline,
        uploads: &mut Uploads,
    ) -> MidgeResult<VerifiedTable> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_sst_finalization");
        let size = usize::try_from(table.length()).unwrap_or(usize::MAX);
        let candidate = table.clone();
        let result = if size > build.limit {
            Err(ResourceBudget::capacity_refusal(
                "single cloud flush record",
                size,
                build.limit,
            ))
        } else {
            self.installed
                .stores
                .upload_table(table, self.fs.as_ref(), deadline, build.budget)
        };
        self.discard_staging(&candidate, scratch, owner);
        let table = result?;
        uploads.add(&table)?;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_cloud_sst_upload");
        Ok(table)
    }

    fn discard_staging(
        &self,
        candidate: &VerifiedTable,
        scratch: &ScratchCharge<'_>,
        owner: &CloudFlushHandle,
    ) {
        // Removal checks the exact local bytes and writer's lease. When it
        // fails, keep the file charged independently of the next partition.
        let removed = owner
            .control
            .discard_staging(&self.fs, &self.installed, candidate);
        scratch.finish_candidate(removed.is_ok());
    }
}

impl Writer {
    pub(super) fn read_flush(
        &mut self,
        request: &ReadRequest,
        timeout: OperationDeadline,
    ) -> MidgeResult<Read> {
        let deadline = timeout.earlier(request.deadline);
        self.check_table_edit(&request.installed, &deadline)?;
        let selected = self.read_history_selection()?;
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| invalid("missing private cache"))?;
        let local = LocalSegments::new(cache);
        let pin = cache.pin_family(request.family, request.through, &deadline)?;
        // Transactions after the shared tip are strictly ordered. Only a
        // cut beyond it can overlap selected private rows.
        let private = if request.through > selected.wal_through() {
            // The check walks back to the cache's ancestor, which can be
            // older than the captured root.
            Some((
                PrivateFlushRead::capture(cache, selected.root(), self.tip)?,
                self.retirement.pin(self.cache_generation, true)?,
            ))
        } else {
            None
        };
        Ok(Read {
            selected,
            store: self.store.clone(),
            private,
            local,
            pin,
        })
    }

    pub(super) fn publish_flush(
        &mut self,
        staged: Checked,
        timeout: OperationDeadline,
    ) -> MidgeResult<Receipt> {
        let deadline = timeout.earlier(staged.deadline);
        let id = staged
            .outputs
            .last()
            .ok_or_else(|| invalid("empty flush"))?
            .id();
        let through = staged.through;
        // The verified private snapshot had no unpublished transactions for
        // this family through the cut. The live pin excludes new ones until
        // the frontier is selected. A later seal may extend the WAL.
        let selected = self.publish_table_edit(
            &staged.read.selected,
            &deadline,
            Some(&staged.wal),
            |catalog, id| catalog.stage(id, vec![], 0, Some(through), staged.outputs.clone()),
            |selected| {
                if selected.catalog().family_frontier(id.family)? != through {
                    return Err(invalid("cloud flush receipt mismatch"));
                }
                for output in &staged.outputs {
                    if selected.catalog().live_table(output.id())? != output {
                        return Err(invalid("cloud flush output generation mismatch"));
                    }
                }
                Ok(())
            },
        )?;
        staged.read.pin.commit();
        Ok((selected, id))
    }
}
