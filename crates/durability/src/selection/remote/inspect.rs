//! A live inspection covers the shared selection and only the selected
//! private suffix. It owns no writer, seal or publication capability.
use super::{
    cache, history, invalid, Arc, BlockingCloud, Catalog, CloudCheckpoint, Control, ControlStore,
    Link, MidgeError, MidgeResult, Namespace, OperationDeadline, ResourceBudget, Root, Writer,
    MAX_ROOT_BYTES,
};
use crate::selection::{history::verify_cache_suffix, local};
use cntryl_midge_core::common::{resource_budget::ResourceReservation, DeadlineScope};
use cntryl_midge_core::io::{scope_read_fs, Fs, ReadFs};

pub struct CloudInspection {
    _pin: Arc<super::CloudSelection>,
    // The installed view can be older than the root that inspection reads.
    _history: Arc<super::retirement::Cut>,
    _private: Arc<()>,
    store: ControlStore,
    control: Control,
    tip: Option<Link>,
    fs: Arc<dyn Fs>,
    namespace: Namespace,
    private: Root,
    through: u64,
    sequence_floor: u64,
    memory: ResourceBudget,
    charge: Arc<ResourceReservation>,
}

impl Writer {
    pub(super) fn capture_inspection(
        &self,
        checkpoint: &CloudCheckpoint,
        memory: ResourceBudget,
        deadline: OperationDeadline,
    ) -> MidgeResult<CloudInspection> {
        self.cache_worker(&deadline)?;
        if !checkpoint.installed.matches_catalog(self)
            || checkpoint.cloud_through
                != self
                    .tip
                    .map_or(self.selected.anchor_sequence, |tip| tip.last_sequence)
            || self.current.selected.digest != self.selected.identity()?
        {
            return Err(MidgeError::Fenced(
                "cloud inspection selection changed".into(),
            ));
        }
        let fs = self
            .cache
            .as_ref()
            .ok_or_else(|| invalid("missing private cache"))?
            .fs
            .clone();
        let payload = usize::try_from(
            self.selected
                .manifest
                .length
                .saturating_add(self.selected.intents.length),
        )
        .map_err(|_| invalid("cloud inspection catalog extent"))?;
        let bytes = self
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(3 * MAX_ROOT_BYTES + size_of::<CloudInspection>());
        let charge = Arc::new(memory.reserve(bytes, "cloud inspection cut")?);
        let scoped = scope_read_fs(fs.clone(), DeadlineScope::new(deadline));
        let database = self.selected.database;
        let namespace = Namespace::read_local(scoped.as_ref())?
            .filter(|ns| ns.matches_local(database, true))
            .ok_or_else(|| invalid("foreign inspection cache"))?;
        let private = local::read(scoped.as_ref(), database)?;
        let active = private
            .active
            .ok_or_else(|| invalid("missing private WAL"))?;
        let prefix = checkpoint.prefix;
        if private.epoch != self.current.epoch
            || private.owner != self.current.owner
            || private.epoch != prefix.writer_epoch
            || active.segment != prefix.segment_id
            || active.end != prefix.end_offset
            || private.sequence_limit != prefix.sequence_limit
            || private.sequence_limit != self.selected.sequence_limit
        {
            return Err(MidgeError::Fenced("cloud inspection prefix changed".into()));
        }
        self.cache_worker(&deadline)?;
        Ok(CloudInspection {
            _pin: checkpoint.installed.clone(),
            _history: self.retirement.pin(self.selected.generation, true)?,
            _private: self.inspections.clone(),
            store: self.store.clone(),
            control: self.current.clone(),
            tip: self.tip,
            fs,
            namespace,
            private,
            through: prefix.through,
            sequence_floor: self.sequence_floor,
            memory,
            charge,
        })
    }
}

impl CloudInspection {
    fn recheck(
        &self,
        io: &BlockingCloud<'_>,
        fs: &dyn ReadFs,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        // The owner keeps renewing its lease during a long inspection.
        let (control, _) = self.store.load(io)?;
        if !control.same_selection(&self.control)
            || Namespace::read_local(fs)? != Some(self.namespace)
            || local::read(fs, self.store.database)? != self.private
        {
            return Err(MidgeError::Fenced(
                "selection changed during cloud inspection".into(),
            ));
        }
        self.store
            .check_namespaces(super::Purpose::Shared, self.control.namespace, deadline)
    }

    /// Check both chains and all selected tables without publishing a cut.
    ///
    /// # Errors
    /// Refuses a foreign cache, changed selection, damaged object, expired
    /// deadline or insufficient memory. Discard counters on any failure.
    pub fn inspect(
        &self,
        fs: &Arc<dyn Fs>,
        deadline: OperationDeadline,
    ) -> MidgeResult<local::Inspection> {
        if !Arc::ptr_eq(fs, &self.fs) {
            return Err(MidgeError::Fenced("foreign cloud inspection cache".into()));
        }
        let scoped = scope_read_fs(fs.clone(), DeadlineScope::new(deadline));
        let io = self
            .store
            .io(&deadline)
            .with_reservation(self.charge.clone());
        self.recheck(&io.control, scoped.as_ref(), &deadline)?;
        let root = self
            .control
            .selected
            .read(&io.control, self.store.database)?;
        cache::validate_cache(&io, &self.private, &root)?;
        Catalog::read(scoped.as_ref(), &self.private)?;
        let catalog = Catalog::read_cloud_metadata(&io.control, &root)?;
        let mut report = local::Inspection::for_catalog(&root, &catalog);
        let memory = self.memory.clone().into();
        for table in catalog.selected_tables() {
            let properties = table.inspect_remote(
                fs.clone(),
                self.store.stores.sst.clone(),
                &deadline,
                &memory,
            )?;
            report.table(&properties);
        }

        let mut count = |txn, row, _| {
            report.record(txn, &row);
            Ok(())
        };
        let tip = history::verify_with(&io.wal, &root, &catalog, |txn, row, age| {
            count(txn, row, age.is_some())
        })?;
        if tip != self.tip {
            return Err(invalid("cloud inspection WAL tip mismatch"));
        }
        let last = verify_cache_suffix(scoped.as_ref(), &self.private, tip, &catalog, count)?;
        // Reservations raise the private worker's next sequence. They never
        // add a transaction or advance the report's observed WAL boundary.
        if last.link.last_sequence.max(self.sequence_floor) != self.through {
            return Err(invalid("private inspection WAL boundary mismatch"));
        }
        self.recheck(&io.control, scoped.as_ref(), &deadline)?;
        Ok(report)
    }
}
