//! The WAL worker is the sole owner of both the append proof and the local
//! selector. A catalog operation cannot select an unbarriered WAL suffix.
use super::{
    bounded, enqueue, invalid, start_journal_worker, with_effect, Arc, Duration, Journal, Log,
    MidgeError, MidgeResult, Mutex, PendingWriterEffect, Progress, Request, ResourceBudget,
    ResourceReservation, RwLock, Sender, WalWriter, Worker, WriteAuthority,
};
use crate::lease::LeaderStore;
use crate::metadata::accounting::{Medium, OperationKind, Origin, Owner};
use crate::selection::{local, table::VerifiedTable, Catalog, Identity, Root, MAX_ROOT_BYTES};
use cntryl_midge_core::common::{OperationDeadline, Severity, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::Fs;
use cntryl_midge_table::sst::v6::TAIL_BYTES;

mod publication;
use super::super::retirement::Views;
pub use publication::{CatalogEdit, CatalogOutcome};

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

    fn read(
        journal: &Journal,
        deadline: OperationDeadline,
        views: Arc<Views>,
    ) -> MidgeResult<Self> {
        journal.ready()?;
        let selected = &journal.selector.selected;
        let payload = usize::try_from(selected.manifest.length + selected.intents.length)
            .map_err(|_| invalid("catalog extent"))?;
        // Reserve the decoded maps and both owned copies of the immutable
        // root. Release temporary metadata and fingerprint buffers on return.
        let retained = journal
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(size_of::<Self>() + size_of::<Root>());
        let charge = journal
            .edit_memory
            .reserve(retained, "selected local catalog")?;
        let scratch = payload.max(MAX_ROOT_BYTES).max(TAIL_BYTES);
        let _buffers = journal
            .edit_memory
            .reserve(scratch, "local catalog verification")?;
        let fs = journal.selector.fs.clone();
        let catalog = Catalog::read(fs.as_ref(), selected)?;
        catalog.validate_root(selected)?;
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
/// Hashing selected files happens outside this critical section.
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
        let writer = start_journal_worker(Log::Local(self), memory)?;
        let handle = CatalogHandle {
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
    table_memory: ResourceBudget,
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
        response: Sender<MidgeResult<LocalSelection>>,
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
        let deadline = OperationDeadline::from_budget(timeout);
        self.submit(deadline, |effect, response| CatalogRequest::Read {
            effect,
            deadline,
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
        let deadline = OperationDeadline::from_budget(timeout);
        remaining(deadline)?;
        expected.validate()?;
        if expected.active.is_none() || expected.remote_ancestor.is_some() {
            return Err(invalid("expected a local catalog root"));
        }
        let bytes = size_of::<Publication>().saturating_add(edit.retained_bytes());
        let charge = self.memory.reserve(bytes, "queued catalog publication")?;
        self.submit(deadline, |effect, response| CatalogRequest::Publish {
            effect,
            deadline,
            publication: Box::new(Publication {
                expected: expected.clone(),
                id,
                edit,
                table_memory: self.memory.clone(),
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
                response,
            } => {
                let result = with_effect(effect, || {
                    remaining(deadline)?;
                    LocalSelection::read(
                        self.log.journal(),
                        deadline,
                        self.retirement.views.clone(),
                    )
                });
                if let Ok(selected) = &result {
                    self.retirement.pin(&selected.root);
                }
                self.catalog_reply(&response, result)
            }
            CatalogRequest::Publish {
                effect,
                deadline,
                publication,
                response,
            } => {
                let result = with_effect(effect, || {
                    remaining(deadline)?;
                    if self.buffered.as_ref().is_some_and(|pending| {
                        !publication.edit.allows_suffix(pending.first_sequence)
                    }) {
                        return Err(MidgeError::Busy("catalog requires a WAL barrier".into()));
                    }
                    let Log::Local(journal) = &mut self.log else {
                        return Err(invalid("catalog edit requires a local journal"));
                    };
                    if !publication.matches_selection(&journal.selector.selected) {
                        return Err(MidgeError::WriteConflict("stale catalog selection".into()));
                    }
                    check_selection(journal, deadline)?;
                    let previous = journal.selector.selected.clone();
                    journal.prunable = self.retirement.prunable(&journal.catalog);
                    let tables =
                        super::super::retirement::Tables::capture(journal, &publication.edit);
                    let operation = publication.accounting.map(|(owner, origin, medium)| {
                        owner.begin(OperationKind::Checkpoint, origin, medium)
                    });
                    let result = publication.edit.apply(
                        journal,
                        publication.id,
                        deadline,
                        &publication.table_memory,
                        operation.as_ref(),
                    );
                    if let Some(operation) = operation {
                        operation.finish(result.is_ok());
                    }
                    let outcome = result?;
                    self.retirement.defer(journal, &previous, tables);
                    self.progress.lock().pressure = journal.history_pressure()?;
                    Ok(outcome)
                });
                self.catalog_reply(&response, result)
            }
        }
    }
}
