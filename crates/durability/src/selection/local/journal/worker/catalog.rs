//! The WAL worker is the sole owner of both the append proof and the local
//! selector. A catalog operation cannot select an unbarriered WAL suffix.
use super::{
    bounded, enqueue, invalid, start_journal_worker, with_effect, Arc, Duration, Journal, Log,
    MidgeError, MidgeResult, Mutex, PendingWriterEffect, Progress, Request, ResourceBudget,
    ResourceReservation, RwLock, Sender, WalWriter, Worker, WriteAuthority,
};
use crate::lease::LeaderStore;
use crate::metadata::accounting::{Medium, OperationKind, Origin, Owner};
use crate::selection::{
    history, local,
    table::{DurableTable, FrozenFlush, VerifiedTable},
    Catalog, Identity, Root, MAX_ROOT_BYTES,
};
use cntryl_midge_core::common::{OperationDeadline, Severity, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::Fs;
use std::sync::atomic::{AtomicBool, Ordering};

mod publication;
use super::super::retirement::Views;
use publication::Proofs;
pub use publication::{CatalogEdit, CatalogOutcome};

/// An append admitted after capture can invalidate a proof that claimed a
/// cut beyond the selected WAL. Appends never wait for the proof to finish.
pub(super) struct FlushCheck {
    through: u64,
    overlapped: AtomicBool,
}

impl FlushCheck {
    pub(super) fn observe_append(&self, first: u64) {
        if first <= self.through {
            self.overlapped.store(true, Ordering::Release);
        }
    }
}

struct CheckedFlush {
    selection: LocalSelection,
    check: Arc<FlushCheck>,
    table: VerifiedTable,
    retirement: history::FlushRetirement,
}

/// Protects table names of this writer for as long as their set is alive.
#[derive(Clone)]
pub struct ViewProtector(Arc<Views>);

impl ViewProtector {
    /// As [`LocalSelection::protect_view`]. Call it while the tables are still
    /// protected by another view.
    ///
    /// # Errors
    /// Returns a resource limit if the pin cannot be retained.
    pub fn protect(&self, names: &Arc<std::collections::HashSet<String>>) -> MidgeResult<()> {
        self.0.track(names)
    }
}

/// A verified cut remains immutable across later WAL and catalog publications.
pub struct LocalSelection {
    views: Arc<Views>,
    pub(in crate::selection::local) fs: Arc<dyn Fs>,
    root: Arc<Root>,
    catalog: Catalog,
    _charge: ResourceReservation,
}

impl LocalSelection {
    /// The WAL and table readers must use the same filesystem instance,
    /// including when the caller supplies an injected filesystem.
    #[must_use]
    pub fn belongs_to(&self, fs: &Arc<dyn Fs>) -> bool {
        Arc::ptr_eq(&self.fs, fs)
    }

    #[must_use]
    pub fn root(&self) -> &Root {
        &self.root
    }

    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Register the immutable family view while this catalog is still pinned.
    /// The journal releases its protection when the last reader drops the set.
    ///
    /// # Errors
    /// Returns a resource limit if the pin cannot be retained.
    pub fn protect_view(&self, names: &Arc<std::collections::HashSet<String>>) -> MidgeResult<()> {
        self.views.track(names)
    }

    /// A handle that protects tables without keeping this catalog cut pinned.
    #[must_use]
    pub fn view_protector(&self) -> ViewProtector {
        ViewProtector(self.views.clone())
    }

    fn read(
        journal: &Journal,
        deadline: OperationDeadline,
        views: Arc<Views>,
        memory: &ResourceBudget,
    ) -> MidgeResult<Self> {
        journal.ready()?;
        let selected = &journal.selector.selected;
        let payload = usize::try_from(selected.manifest.length + selected.intents.length)
            .map_err(|_| invalid("catalog extent"))?;
        // Reserve the decoded maps and both owned copies of the immutable
        // root. Release the temporary metadata buffer on return.
        let retained = journal
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(size_of::<Self>() + size_of::<Root>());
        let charge = memory.reserve(retained, "selected local catalog")?;
        let _buffers = memory.reserve(payload.max(MAX_ROOT_BYTES), "local catalog verification")?;
        let fs = journal.selector.fs.clone();
        let catalog = journal.catalog.reread(fs.as_ref(), selected)?;
        check_selection(journal, deadline)?;
        Ok(Self {
            views,
            fs,
            root: Arc::new(selected.clone()),
            catalog,
            _charge: charge,
        })
    }
}

/// Check the predecessor under the same epoch guard as local publication.
fn check_selection(journal: &Journal, deadline: OperationDeadline) -> MidgeResult<()> {
    let selector = &journal.selector;
    let root = &selector.selected;
    let mut observed = Err(MidgeError::Fenced("catalog epoch was not checked".into()));
    selector
        .lease
        .with_writer_epoch(
            &selector.lease.journal_holder(root.owner),
            root.epoch,
            remaining(deadline)?.min(DEFAULT_STORAGE_IO_TIMEOUT),
            &mut || {
                observed = local::check_namespace(selector.fs.as_ref(), selector.namespace)
                    .and_then(|()| local::read(selector.fs.as_ref(), root.database));
            },
        )
        .map_err(|error| error.into_writer_effect_error("local catalog selection"))?;
    if observed? != *root {
        return Err(MidgeError::Fenced(
            "local catalog predecessor changed".into(),
        ));
    }
    Ok(())
}

fn remaining(deadline: OperationDeadline) -> MidgeResult<Duration> {
    deadline
        .clamp_nonzero(Duration::MAX)
        .ok_or_else(|| MidgeError::Timeout("catalog request expired".into()))
}

/// The owner of the WAL writer controls the lifetime of this handle.
#[derive(Clone)]
pub struct CatalogHandle {
    fs: Arc<dyn Fs>,
    verified: Arc<Mutex<history::VerifiedSegments>>,
    requests: Sender<Request>,
    progress: Arc<Mutex<Progress>>,
    authority: Arc<RwLock<Option<WriteAuthority>>>,
    memory: ResourceBudget,
    accounting: Option<(Owner, Origin, Medium)>,
}

impl Journal {
    /// Transfer the fresh local journal to one worker for WAL and catalog operations.
    ///
    /// # Errors
    /// Refuses a cloud cache, fenced writer, populated segment or failed worker startup.
    pub fn into_writer_with_catalog(
        mut self,
        memory: ResourceBudget,
    ) -> MidgeResult<(Box<dyn WalWriter>, CatalogHandle)> {
        if self.selector.selected.remote_ancestor.is_some() {
            return Err(invalid("local catalog requested for a cloud cache"));
        }
        self.edit_memory = memory.child(crate::selection::CONTROL_LIMIT);
        let fs = self.selector.fs.clone();
        let writer = start_journal_worker(Log::Local(self), memory)?;
        let handle = CatalogHandle {
            fs,
            verified: Arc::new(Mutex::new(history::VerifiedSegments::new(&writer.memory))),
            requests: writer.requests.clone(),
            progress: writer.progress.clone(),
            authority: writer.authority.clone(),
            memory: writer.memory.clone(),
            accounting: None,
        };
        Ok((Box::new(writer), handle))
    }
}

pub(super) struct Publication {
    expected: Root,
    id: Identity,
    edit: CatalogEdit,
    flush: Option<CheckedFlush>,
    proven: Vec<DurableTable>,
    accounting: Option<(Owner, Origin, Medium)>,
    _charge: ResourceReservation,
}

pub(super) enum CatalogRequest {
    Discard {
        effect: PendingWriterEffect,
        deadline: OperationDeadline,
        candidate: Box<VerifiedTable>,
        response: Sender<MidgeResult<()>>,
        _charge: ResourceReservation,
    },
    Read {
        effect: PendingWriterEffect,
        deadline: OperationDeadline,
        memory: ResourceBudget,
        response: Sender<MidgeResult<LocalSelection>>,
    },
    ReadFlush {
        effect: PendingWriterEffect,
        deadline: OperationDeadline,
        through: u64,
        response: Sender<MidgeResult<(LocalSelection, Arc<FlushCheck>)>>,
    },
    Publish {
        effect: PendingWriterEffect,
        deadline: OperationDeadline,
        publication: Box<Publication>,
        response: Sender<MidgeResult<CatalogOutcome>>,
    },
}

impl CatalogHandle {
    /// Discard the exact local output of a compute task rejected before publication.
    ///
    /// # Errors
    /// Refuses changed files, selected or retired tables and stale writers.
    pub fn discard_candidate(&self, output: &VerifiedTable, timeout: Duration) -> MidgeResult<()> {
        let deadline = OperationDeadline::from_budget(timeout);
        let charge = self.memory.reserve(
            size_of::<VerifiedTable>().saturating_add(output.remote_pin_bytes()),
            "unsubmitted compaction proof",
        )?;
        self.submit(deadline, |effect, response| CatalogRequest::Discard {
            effect,
            deadline,
            candidate: Box::new(output.clone()),
            response,
            _charge: charge,
        })
    }

    /// Attribute this task's prepared and settled table edits to its original
    /// owner and origin, even if the writer finishes after a caller timeout.
    #[must_use]
    pub fn with_accounting(&self, owner: &Owner, origin: Origin, medium: Medium) -> Self {
        Self {
            accounting: Some((owner.clone(), origin, medium)),
            ..self.clone()
        }
    }

    /// Obtain the verified selection at one point in the WAL worker's queue.
    ///
    /// # Errors
    /// Reports admission, budget, verification, deadline and writer authority failures.
    pub fn selected(&self, timeout: Duration) -> MidgeResult<LocalSelection> {
        self.read(timeout, self.memory.clone())
    }

    /// The selection that an edit of this caller just published. A shortage of
    /// memory must not leave such an edit unresolved, so it is never refused.
    ///
    /// # Errors
    /// Returns the other errors of [`Self::selected`].
    pub fn published(&self, timeout: Duration) -> MidgeResult<LocalSelection> {
        self.read(timeout, self.memory.committed())
    }

    fn read(&self, timeout: Duration, memory: ResourceBudget) -> MidgeResult<LocalSelection> {
        let deadline = OperationDeadline::from_budget(timeout);
        self.submit(deadline, |effect, response| CatalogRequest::Read {
            effect,
            deadline,
            memory,
            response,
        })
    }

    /// Submit a catalog change conditional on the selected root. A prepare
    /// uses the publication identity as its pending intent ID. Table intents
    /// may cross later WAL barriers if the exact catalog and epoch still match.
    ///
    /// # Errors
    /// Returns a conflict for a stale root and busy if the edit requires
    /// a barrier for an outstanding append.
    /// Missing receipts after admission have an unknown publication outcome.
    pub fn publish(
        &self,
        expected: &Root,
        id: Identity,
        edit: CatalogEdit,
        timeout: Duration,
    ) -> MidgeResult<CatalogOutcome> {
        self.publish_with_flush_budget(expected, id, edit, timeout, &self.memory)
    }

    /// Use the caller's reserved flush memory for work outside the journal.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::publish`].
    #[doc(hidden)]
    pub fn publish_with_flush_budget(
        &self,
        expected: &Root,
        id: Identity,
        edit: CatalogEdit,
        timeout: Duration,
        flush_memory: &ResourceBudget,
    ) -> MidgeResult<CatalogOutcome> {
        self.publish_proven(expected, id, edit, &[], timeout, Some(flush_memory))
    }

    /// Sync and check new outputs on the calling thread.
    ///
    /// # Errors
    /// Returns the errors of [`VerifiedTable::make_durable`].
    pub fn make_durable<'a>(
        &self,
        outputs: impl IntoIterator<Item = &'a VerifiedTable>,
    ) -> MidgeResult<Vec<DurableTable>> {
        outputs
            .into_iter()
            .map(|table| table.make_durable(self.fs.as_ref()))
            .collect()
    }

    /// Publish an edit whose outputs the caller may already have made durable.
    /// Every other output is synced and checked on this thread.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::publish`].
    pub fn publish_proven(
        &self,
        expected: &Root,
        id: Identity,
        edit: CatalogEdit,
        proven: &[DurableTable],
        timeout: Duration,
        flush_memory: Option<&ResourceBudget>,
    ) -> MidgeResult<CatalogOutcome> {
        let flush_memory = flush_memory.unwrap_or(&self.memory);
        let deadline = OperationDeadline::from_budget(timeout);
        remaining(deadline)?;
        expected.validate()?;
        if expected.active.is_none() || expected.remote_ancestor.is_some() {
            return Err(invalid("expected a local catalog root"));
        }
        let flush = match &edit {
            CatalogEdit::Flush { built, through } => {
                let (selection, check) =
                    self.submit(deadline, |effect, response| CatalogRequest::ReadFlush {
                        effect,
                        deadline,
                        through: *through,
                        response,
                    })?;
                if !edit.matches_selection(expected, selection.root()) {
                    return Err(MidgeError::WriteConflict("stale catalog selection".into()));
                }
                let fs = selection.fs.as_ref();
                let table = built.table().id();
                if table.database != selection.root().database
                    || !selection.catalog().is_live(table.family)
                {
                    return Err(invalid("foreign flush output"));
                }
                let proof = FrozenFlush::resume(built, *through, flush_memory)?;
                let retirement = history::check_flush(
                    fs,
                    selection.root(),
                    selection.catalog(),
                    &proof,
                    &mut self.verified.lock(),
                )?;
                let table = proof.into_verified()?;
                Some(CheckedFlush {
                    selection,
                    check,
                    table,
                    retirement,
                })
            }
            _ => None,
        };
        // A new output is checked here, never on the journal thread.
        let outputs = match (&edit, &flush) {
            (CatalogEdit::Compact { outputs, .. }, _) => outputs.as_slice(),
            (_, Some(flush)) => std::slice::from_ref(&flush.table),
            _ => &[],
        };
        let mut checked = proven.to_vec();
        let unproven = outputs
            .iter()
            .filter(|table| !proven.iter().any(|proof| proof.table() == *table));
        checked.extend(self.make_durable(unproven)?);
        let bytes = size_of::<Publication>()
            .saturating_add(edit.retained_bytes())
            .saturating_add(checked.capacity() * size_of::<DurableTable>());
        let charge = self.memory.reserve(bytes, "queued catalog publication")?;
        self.submit(deadline, |effect, response| CatalogRequest::Publish {
            effect,
            deadline,
            publication: Box::new(Publication {
                expected: expected.clone(),
                id,
                edit,
                flush,
                proven: checked,
                accounting: self.accounting.clone(),
                _charge: charge,
            }),
            response,
        })
    }

    fn submit<T>(
        &self,
        deadline: OperationDeadline,
        request: impl FnOnce(PendingWriterEffect, Sender<MidgeResult<T>>) -> CatalogRequest,
    ) -> MidgeResult<T> {
        let (effect, _group) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, remaining(deadline)?)?;
        let (response, receiver) = bounded(1);
        let request = request(effect, response);
        let publishing = matches!(request, CatalogRequest::Publish { .. });
        remaining(deadline)?;
        enqueue(&self.requests, &self.progress, Request::Catalog(request))?;
        receiver
            .recv_timeout(deadline.remaining())
            .map_err(|error| {
                if publishing {
                    MidgeError::OutcomeUnknown(format!("catalog receipt unavailable: {error}"))
                } else if error.is_timeout() {
                    MidgeError::Timeout("catalog selection expired".into())
                } else {
                    MidgeError::Fenced("catalog worker stopped".into())
                }
            })?
    }
}

impl Worker {
    fn read_flush(
        &mut self,
        through: u64,
        deadline: OperationDeadline,
    ) -> MidgeResult<(LocalSelection, Arc<FlushCheck>)> {
        if self.flush_check.strong_count() != 0 {
            return Err(MidgeError::Busy("another flush check is active".into()));
        }
        if self
            .buffered
            .as_ref()
            .is_some_and(|pending| pending.first_sequence <= through)
        {
            return Err(MidgeError::Busy("catalog requires a WAL barrier".into()));
        }
        let selected = LocalSelection::read(
            self.log.journal(),
            deadline,
            self.retirement.views.clone(),
            &self.log.journal().edit_memory,
        )?;
        let check = Arc::new(FlushCheck {
            through,
            overlapped: AtomicBool::new(false),
        });
        self.retirement.pin(&selected.root);
        self.flush_check = Arc::downgrade(&check);
        Ok((selected, check))
    }

    fn discard_candidate(
        &self,
        candidate: &VerifiedTable,
        deadline: OperationDeadline,
    ) -> MidgeResult<()> {
        let Log::Local(journal) = &self.log else {
            return Err(invalid("discard requires a local journal"));
        };
        journal.ready()?;
        let selector = &journal.selector;
        let root = &selector.selected;
        let fs = selector.fs.as_ref();
        let mut result = Err(invalid("unconfirmed candidate ownership"));
        selector
            .lease
            .with_writer_epoch(
                &selector.lease.journal_holder(root.owner),
                root.epoch,
                remaining(deadline)?.min(DEFAULT_STORAGE_IO_TIMEOUT),
                &mut || {
                    if local::check_namespace(fs, selector.namespace).is_ok()
                        && local::read(fs, root.database).is_ok_and(|current| current == *root)
                    {
                        result = journal.catalog.discard_candidate(fs, candidate);
                    }
                },
            )
            .map_err(|error| error.into_writer_effect_error("discard compaction candidate"))?;
        result
    }

    fn catalog_reply<T>(&self, response: &Sender<MidgeResult<T>>, result: MidgeResult<T>) -> bool {
        let failed = self.log.journal().selector.fenced
            || result.as_ref().is_err_and(|error| {
                matches!(
                    error.severity(),
                    Severity::Fenced | Severity::OutcomeUnknown
                )
            });
        if failed {
            self.progress.lock().stopped = true;
        }
        let _ = response.send(result);
        failed
    }

    fn apply_publication(
        &mut self,
        publication: Publication,
        deadline: OperationDeadline,
    ) -> MidgeResult<CatalogOutcome> {
        remaining(deadline)?;
        if self
            .buffered
            .as_ref()
            .is_some_and(|pending| !publication.edit.allows_suffix(pending.first_sequence))
        {
            return Err(MidgeError::Busy("catalog requires a WAL barrier".into()));
        }
        let Log::Local(journal) = &mut self.log else {
            return Err(invalid("catalog edit requires a local journal"));
        };
        let selected = &journal.selector.selected;
        if !publication
            .edit
            .matches_selection(&publication.expected, selected)
            || publication.flush.as_ref().is_some_and(|flush| {
                flush.check.overlapped.load(Ordering::Acquire)
                    || !publication
                        .edit
                        .matches_selection(flush.selection.root(), selected)
            })
        {
            return Err(MidgeError::WriteConflict("stale catalog selection".into()));
        }
        check_selection(journal, deadline)?;
        let previous = journal.selector.selected.clone();
        journal.prunable = self.retirement.prunable(&journal.catalog);
        let tables = super::super::retirement::Tables::capture(journal, &publication.edit);
        let operation = publication
            .accounting
            .map(|(owner, origin, medium)| owner.begin(OperationKind::Checkpoint, origin, medium));
        let result = publication.edit.apply(
            journal,
            publication.id,
            deadline,
            Proofs {
                flush: publication.flush.as_ref(),
                outputs: &publication.proven,
            },
            operation.as_ref(),
        );
        if let Some(operation) = operation {
            operation.finish(result.is_ok());
        }
        let outcome = result?;
        self.retirement.defer(journal, &previous, tables);
        self.progress.lock().pressure = journal.history_pressure()?;
        Ok(outcome)
    }

    pub(super) fn catalog(&mut self, request: CatalogRequest) -> bool {
        match request {
            CatalogRequest::Discard {
                effect,
                deadline,
                candidate,
                response,
                _charge,
            } => {
                let result = with_effect(effect, || self.discard_candidate(&candidate, deadline));
                self.catalog_reply(&response, result)
            }
            CatalogRequest::Read {
                effect,
                deadline,
                memory,
                response,
            } => {
                let result = with_effect(effect, || {
                    remaining(deadline)?;
                    LocalSelection::read(
                        self.log.journal(),
                        deadline,
                        self.retirement.views.clone(),
                        &memory,
                    )
                });
                if let Ok(selected) = &result {
                    self.retirement.pin(&selected.root);
                }
                self.catalog_reply(&response, result)
            }
            CatalogRequest::ReadFlush {
                effect,
                deadline,
                through,
                response,
            } => {
                let result = with_effect(effect, || self.read_flush(through, deadline));
                self.catalog_reply(&response, result)
            }
            CatalogRequest::Publish {
                effect,
                deadline,
                publication,
                response,
            } => {
                let result = with_effect(effect, || self.apply_publication(*publication, deadline));
                self.catalog_reply(&response, result)
            }
        }
    }
}
