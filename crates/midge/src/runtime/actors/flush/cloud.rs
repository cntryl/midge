//! The bounded flush worker publishes the immutable cut through the cloud
//! owner, then pins the new family before returning to the runtime.
use super::{
    run_selected, Arc, AtomicBool, FlushIdentity, FlushWorkerResult, MidgeError, MidgeResult,
};
use crate::runtime::{
    memory::EngineMemory, read_snapshot::SelectedTables, sst_read_view::SstReadView,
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
    pub handle: CloudFlushHandle,
    pub flush: CloudFlush,
    pub timeout: Duration,
    pub memory: EngineMemory,
}

pub(crate) struct CloudFlushCompletion {
    pub identity: FlushIdentity,
    pub result: MidgeResult<CloudFlushReceipt>,
}

/// Keep both verified cuts and the pinned family together until installation.
/// The view cannot be paired with another publication or another provider.
pub(crate) struct CloudFlushReceipt {
    installed: Arc<CloudSelection>,
    selected: Arc<CloudSelection>,
    table: TableId,
    view: Arc<SstReadView>,
}

impl CloudFlushReceipt {
    pub(crate) fn selected(&self) -> &Arc<CloudSelection> {
        &self.selected
    }

    pub(crate) fn table_id(&self) -> TableId {
        self.table
    }

    pub(crate) fn into_view(self, current: &Arc<CloudSelection>) -> MidgeResult<Arc<SstReadView>> {
        if !Arc::ptr_eq(&self.installed, current) {
            return Err(MidgeError::WriteConflict(
                "stale cloud flush receipt".into(),
            ));
        }
        Ok(self.view)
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
        run_selected(
            finished,
            output,
            move || self.execute(budget, deadline),
            |result| FlushWorkerResult::Cloud(Box::new(CloudFlushCompletion { identity, result })),
        );
    }

    fn execute(
        self,
        budget: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CloudFlushReceipt> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_build");
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush queue expired".into()));
        }
        let installed = Arc::clone(&self.flush.installed);
        let fs = Arc::clone(&self.flush.fs);
        let (selected, table) = self.handle.publish(self.flush, budget, deadline)?;
        // The remote edit is durable. A failed open must keep the source
        // frozen and force reconciliation, never a second publication.
        let view = check_flush_delta(&installed, &selected, table, self.identity)
            .and_then(|()| {
                SelectedTables::open_cloud(&fs, &selected, table.family, 0, &self.memory, deadline)
            })
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "published cloud flush cannot be installed ({error})"
                ))
            })?;
        Ok(CloudFlushReceipt {
            installed,
            selected,
            table,
            view,
        })
    }
}

// Compare the entire live inventory once on the worker. The catalog stores
// tables in identity order, so excluding the new L0 must yield the exact input.
fn check_flush_delta(
    installed: &CloudSelection,
    selected: &CloudSelection,
    table: TableId,
    identity: FlushIdentity,
) -> MidgeResult<()> {
    let old = installed.catalog();
    let new = selected.catalog();
    if table.family != identity.cf_id
        || table.database != installed.root().database
        || selected.writer_epoch() != identity.writer_epoch
        || selected.has_pending_intents()
        || old.family_frontier(table.family)? >= identity.sequence
        || new.family_frontier(table.family)? != identity.sequence
        || !old.families().eq(new.families())
        || !new
            .tables()
            .any(|(level, file)| level == 0 && file.id() == table)
        || !old
            .tables()
            .eq(new.tables().filter(|(_, file)| file.id() != table))
    {
        return Err(MidgeError::Fenced("unexpected cloud flush catalog".into()));
    }
    for (family, _) in old.families() {
        if family != table.family && old.family_frontier(family)? != new.family_frontier(family)? {
            return Err(MidgeError::Fenced(
                "cloud flush changed another family".into(),
            ));
        }
    }
    Ok(())
}
