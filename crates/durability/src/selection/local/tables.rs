//! File ownership for a single selected family. The factory borrows the
//! catalog throughout the merge. A worker cannot advance a frontier or
//! replace the inputs by writing an SST.
use super::{
    invalid, Catalog, Fs, FsError, FsPath, Identity, Journal, LocalSelection, MidgeError,
    MidgeResult,
};
use crate::selection::{
    remote::CloudSelection,
    table::{FrozenFlush, TableId, VerifiedTable},
};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::{
    resource_budget::ResourceBudget, write_rate::BackgroundWriteLimiter, OperationDeadline,
};
use cntryl_midge_table::memtable::{entry_type_of, SkipListMemtable};
use cntryl_midge_table::sst::traits::{CompactionCursors, DynSstWriter, SstFactory, SstReaderExt};
use cntryl_midge_table::sst::v12::{Properties, Reader};
use std::path::Path;
use std::sync::Arc;

mod output;
#[cfg(test)]
pub(in crate::selection) use output::WRITTEN;

enum Inputs<'a> {
    Local(&'a Catalog),
    Cloud(&'a CloudSelection, OperationDeadline),
}

pub struct TableFactory<'a> {
    fs: Arc<dyn Fs>,
    inputs: Inputs<'a>,
    on_candidate: Option<Box<dyn Fn(TableId) + Send + Sync + 'static>>,
    database: Identity,
    family: u32,
    page_bytes: usize,
    compression: CompressionPolicy,
    limiter: Option<Arc<BackgroundWriteLimiter>>,
}

impl<'a> TableFactory<'a> {
    /// Data block target shared by normal writes and recovery checkpoints.
    pub const DEFAULT_PAGE_BYTES: usize = 64 * 1024;

    /// Pin one selected family for flush or compaction.
    ///
    /// # Errors
    /// Rejects an inactive family or a fenced journal.
    pub fn new(
        journal: &'a Journal,
        family: u32,
        page_bytes: usize,
        compression: CompressionPolicy,
    ) -> MidgeResult<Self> {
        journal.ready()?;
        Self::bind(
            journal.selector.fs.clone(),
            &journal.catalog,
            journal.selector.selected.database,
            family,
            page_bytes,
            compression,
        )
    }

    /// Stage outputs against an immutable selection while the worker owns the journal.
    ///
    /// # Errors
    /// Refuses a retired family or a catalog from a different selection.
    pub fn from_selection(
        selected: &'a LocalSelection,
        family: u32,
        page_bytes: usize,
        compression: CompressionPolicy,
    ) -> MidgeResult<Self> {
        selected.catalog().validate_root(selected.root())?;
        Self::bind(
            selected.fs.clone(),
            selected.catalog(),
            selected.root().database,
            family,
            page_bytes,
            compression,
        )
    }

    /// Compute against a verified shared cut. Only the output candidates
    /// and non-authoritative repair scratch use the staging filesystem.
    ///
    /// # Errors
    /// Rejects a foreign writer, unsettled catalog or retired family.
    pub fn from_cloud_selection(
        selected: &'a CloudSelection,
        staging: Arc<dyn Fs>,
        family: u32,
        page_bytes: usize,
        compression: CompressionPolicy,
        deadline: OperationDeadline,
    ) -> MidgeResult<Self> {
        if selected.writer_epoch() != selected.root().epoch || selected.has_pending_intents() {
            return Err(MidgeError::Fenced(
                "unsettled cloud compaction selection".into(),
            ));
        }
        if !selected.catalog().is_live(family) {
            return Err(invalid("inactive compaction family"));
        }
        Ok(Self {
            fs: staging,
            on_candidate: None,
            inputs: Inputs::Cloud(selected, deadline),
            database: selected.root().database,
            family,
            page_bytes,
            compression,
            limiter: None,
        })
    }

    pub(in crate::selection) fn bind(
        fs: Arc<dyn Fs>,
        catalog: &'a Catalog,
        database: Identity,
        family: u32,
        page_bytes: usize,
        compression: CompressionPolicy,
    ) -> MidgeResult<Self> {
        if !catalog.is_live(family) {
            return Err(invalid("inactive compaction family"));
        }
        Ok(Self {
            fs,
            on_candidate: None,
            inputs: Inputs::Local(catalog),
            database,
            family,
            page_bytes,
            compression,
            limiter: None,
        })
    }

    /// Pace output writes with the engine's shared background limiter.
    #[must_use]
    pub fn with_write_limiter(mut self, limiter: Option<Arc<BackgroundWriteLimiter>>) -> Self {
        self.limiter = limiter;
        self
    }

    /// Register a private compaction candidate before its first write,
    /// including a writer that never reaches output verification.
    #[must_use]
    pub fn observe_candidates(mut self, observe: impl Fn(TableId) + Send + Sync + 'static) -> Self {
        self.on_candidate = Some(Box::new(observe));
        self
    }

    pub(in crate::selection) fn identity(&self, path: &Path) -> MidgeResult<TableId> {
        let name = path
            .to_str()
            .ok_or_else(|| invalid("invalid V12 filename"))?;
        let id = TableId {
            database: self.database,
            family: self.family,
            table: TableId::lookup_key(name)?,
        };
        if id.name() != name {
            return Err(invalid("foreign V12 filename"));
        }
        Ok(id)
    }

    /// Stream the complete frozen family into a new V12 table and verify
    /// the physical output against the source before preparing its intent.
    ///
    /// # Errors
    /// Rejects inconsistent coverage, invalid inputs and insufficient memory.
    pub fn flush<'s>(
        &self,
        source: &'s SkipListMemtable,
        through: u64,
        budget: &ResourceBudget,
    ) -> MidgeResult<FrozenFlush<'s>> {
        self.flush_within(source, through, budget, u64::MAX, |_| {})?
            .ok_or_else(|| invalid("unbounded flush output passed a limit"))
    }

    /// Notify the staging owner before the first write, including builds
    /// that never produce a verified table. Returns `None`, leaving no file,
    /// as soon as the output would grow past `limit` bytes.
    pub(in crate::selection) fn flush_within<'s>(
        &self,
        source: &'s SkipListMemtable,
        through: u64,
        budget: &ResourceBudget,
        limit: u64,
        on_reserved: impl FnOnce(TableId),
    ) -> MidgeResult<Option<FrozenFlush<'s>>> {
        cntryl_midge_core::failpoints::fail_point!("midge::recovery::before_name_reservation");
        let limit = output::OutputLimit::new(limit);
        let writer = self.create_output(limit.clone(), budget.clone())?;
        let name = writer
            .output_name()
            .ok_or_else(|| invalid("missing V12 output ID"))?;
        let path = Path::new(&name);
        let id = self.identity(path)?;
        on_reserved(id);
        cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_name_reservation");
        let written = write_frozen(writer, source, budget, path);
        // A stopped writer has already removed its incomplete file.
        if limit.passed() {
            return Ok(None);
        }
        written?;
        id.verify_flush(self.fs.as_ref(), source, through, budget)
            .map(Some)
    }

    fn create_output(
        &self,
        limit: Arc<output::OutputLimit>,
        budget: ResourceBudget,
    ) -> MidgeResult<Box<dyn DynSstWriter>> {
        cntryl_midge_core::failpoints::fail_point!("midge::sst::inject_no_space_on_create", |_| {
            Err(cntryl_midge_core::common::MidgeError::NoSpace(
                "create V12 output".into(),
            ))
        });
        let id = TableId {
            database: self.database,
            family: self.family,
            table: *uuid::Uuid::new_v4().as_bytes(),
        };
        if let Some(observe) = &self.on_candidate {
            observe(id);
        }
        output::create(
            self.fs.clone(),
            id,
            self.page_bytes,
            self.compression.clone(),
            self.limiter.clone(),
            limit,
            budget,
        )
    }

    /// Validate the entire finished file before it can enter the intent set.
    ///
    /// # Errors
    /// Rejects a foreign path, changed contents or insufficient verification memory.
    pub fn verify_output(&self, name: &str, budget: ResourceBudget) -> MidgeResult<VerifiedTable> {
        self.verify_output_with_properties(name, budget)
            .map(|(table, _)| table)
    }

    /// Return the candidate proof and properties checked on the same handle.
    ///
    /// # Errors
    /// Rejects a foreign path, invalid candidate or insufficient verification memory.
    pub fn verify_output_with_properties(
        &self,
        name: &str,
        budget: ResourceBudget,
    ) -> MidgeResult<(VerifiedTable, Properties)> {
        self.identity(Path::new(name))?
            .verify_with_properties(self.fs.as_ref(), budget.into())
    }

    fn open_selected(&self, path: &Path, budget: ResourceBudget) -> MidgeResult<Reader<'static>> {
        let id = self.identity(path)?;
        let memory = budget.into();
        let pin = match self.inputs {
            Inputs::Local(catalog) => catalog
                .tables()
                .find_map(|(_, table)| (table.id() == id).then_some(table))
                .ok_or_else(|| invalid("unselected compaction input"))?
                .pin_local(self.fs.as_ref(), &memory)?,
            Inputs::Cloud(selected, deadline) => {
                selected.pin_compaction(id, self.fs.clone(), deadline, &memory)?
            }
        };
        pin.reader(memory)
    }
}

fn write_frozen(
    mut writer: Box<dyn DynSstWriter>,
    source: &SkipListMemtable,
    budget: &ResourceBudget,
    path: &Path,
) -> MidgeResult<()> {
    source.visit_frozen_versions(budget, |key, value, seq, expiration, op| {
        writer.add_sorted_with_meta(key, value, seq, entry_type_of(op), expiration)
    })?;
    source.visit_frozen_ranges(|range| {
        writer.add_range_tombstone(&range.start, &range.end, range.seq)
    })?;
    writer.finish_to_path(path)
}

impl SstFactory for TableFactory<'_> {
    fn output_fs(&self) -> Arc<dyn Fs> {
        self.fs.clone()
    }

    fn compaction_scratch_cleanup_verified(&self) -> bool {
        // Sorted output goes directly to a unique candidate. There is no
        // second scratch file or rename to clean up.
        true
    }

    fn create_for_compaction(&self, budget: ResourceBudget) -> MidgeResult<Box<dyn DynSstWriter>> {
        self.create_output(output::OutputLimit::new(u64::MAX), budget)
    }

    fn open_for_compaction(
        &self,
        path: &Path,
        budget: ResourceBudget,
    ) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.open_selected(path, budget)?.into_compaction()
    }

    fn open_compaction_cursors(
        &self,
        path: &Path,
        budget: ResourceBudget,
    ) -> MidgeResult<CompactionCursors> {
        self.open_selected(path, budget)?.compaction_cursors()
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn create(&self) -> MidgeResult<Box<dyn DynSstWriter>> {
        self.create_for_compaction(ResourceBudget::new(usize::MAX))
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn open(&self, path: &Path) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.open_for_compaction(path, ResourceBudget::new(usize::MAX))
    }
}
