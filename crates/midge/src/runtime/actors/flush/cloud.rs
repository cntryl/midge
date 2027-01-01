//! The bounded flush worker publishes the immutable cut through the cloud
//! owner, then pins the new family before returning to the runtime.
use super::{
    run_selected, Arc, AtomicBool, FlushIdentity, FlushWorkerResult, MidgeError, MidgeResult,
};
use crate::runtime::{
    memory::EngineMemory, read_snapshot::PreparedCloudView, sst_read_view::SstReadView,
};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, OperationDeadline};
use cntryl_midge_durability::selection::{
    remote::{CloudFlush, CloudFlushHandle, CloudSelection},
    table::TableId,
};
use crossbeam::channel::Sender;
use std::time::Duration;

pub(crate) struct CloudFlushTask {
    pub identity: FlushIdentity,
    pub builds: super::FlushBuildMetrics,
    pub handle: CloudFlushHandle,
    pub flush: CloudFlush,
    pub previous: Arc<SstReadView>,
    pub timeout: Duration,
    /// A fresh budget for proving and publishing what was staged. Without
    /// one, `timeout` covers the whole flush.
    pub publish_budget: Option<Duration>,
    pub memory: EngineMemory,
}

pub(crate) struct CloudFlushCompletion {
    pub identity: FlushIdentity,
    pub publish_ns: Option<u64>,
    pub result: MidgeResult<CloudFlushReceipt>,
}

/// Keep both verified cuts and the pinned family together until installation.
/// The view cannot be paired with another publication or another provider.
pub(crate) struct CloudFlushReceipt {
    /// Every table of this flush, in catalog order. Never empty.
    tables: Vec<TableId>,
    pub(crate) view: PreparedCloudView,
    pub(crate) output_bytes: u64,
}

impl CloudFlushReceipt {
    pub(crate) fn selected(&self) -> &Arc<CloudSelection> {
        self.view.selected()
    }

    pub(crate) fn tables(&self) -> &[TableId] {
        &self.tables
    }
}

impl CloudFlushTask {
    pub(super) fn run(
        self,
        finished: &AtomicBool,
        output: &Sender<FlushWorkerResult>,
        budget: &ResourceBudget,
        deadline: &OperationDeadline,
    ) {
        let identity = self.identity;
        let builds = self.builds.clone();
        run_selected(
            finished,
            output,
            Some(&builds),
            move |on_staged| self.execute(budget, deadline, on_staged),
            |result, publish_ns| {
                FlushWorkerResult::Cloud(Box::new(CloudFlushCompletion {
                    identity,
                    publish_ns,
                    result,
                }))
            },
        );
    }

    pub(crate) fn execute(
        self,
        budget: &ResourceBudget,
        deadline: &OperationDeadline,
        on_staged: impl FnOnce(),
    ) -> MidgeResult<CloudFlushReceipt> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_build");
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush queue expired".into()));
        }
        let installed = Arc::clone(&self.flush.installed);
        let fs = Arc::clone(&self.flush.fs);
        let publish_budget = self.publish_budget;
        let mut publication = *deadline;
        let (selected, table) =
            self.handle
                .publish_observed(self.flush, budget, deadline, || {
                    on_staged();
                    // Build and upload grow with the output. What follows must
                    // not be left with whatever they did not use.
                    if let Some(budget) = publish_budget {
                        publication = OperationDeadline::from_budget(budget);
                    }
                    publication
                })?;
        // The remote edit is durable. A failed open must keep the source
        // frozen and force reconciliation, never a second publication.
        check_flush_delta(&installed, &selected, table, self.identity)
            .and_then(|(tables, output_bytes)| {
                let view = PreparedCloudView::open(
                    installed,
                    selected,
                    table.family,
                    &self.previous,
                    &fs,
                    &self.memory,
                    &publication,
                )?;
                Ok(CloudFlushReceipt {
                    tables,
                    view,
                    output_bytes,
                })
            })
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "published cloud flush cannot be installed ({error})"
                ))
            })
    }
}

// Compare the entire live inventory once on the worker. The catalog stores
// tables in identity order, so excluding the new L0s must yield the exact input.
fn check_flush_delta(
    installed: &CloudSelection,
    selected: &CloudSelection,
    table: TableId,
    identity: FlushIdentity,
) -> MidgeResult<(Vec<TableId>, u64)> {
    let old = installed.catalog();
    let new = selected.catalog();
    let mut originals = old.tables().peekable();
    let mut tables = Vec::new();
    let mut bytes = 0_u64;
    for (level, file) in new.tables() {
        if originals.peek() == Some(&(level, file)) {
            originals.next();
        } else if level == 0 && file.id().family == identity.cf_id {
            tables.push(file.id());
            bytes = bytes.saturating_add(file.length());
        } else {
            return Err(MidgeError::Fenced("foreign cloud flush output".into()));
        }
    }
    if table.family != identity.cf_id
        || table.database != installed.root().database
        || selected.writer_epoch() != identity.writer_epoch
        || selected.has_pending_intents()
        || old.family_frontier(table.family)? >= identity.sequence
        || new.family_frontier(table.family)? != identity.sequence
        || originals.next().is_some()
        || !tables.contains(&table)
    {
        return Err(MidgeError::Fenced("unexpected cloud flush catalog".into()));
    }
    Ok((tables, bytes))
}
