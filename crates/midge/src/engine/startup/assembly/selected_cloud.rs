//! Open a shared selection and retain its exclusive cache lock.
//! A cache with prior state must pass exact same-cache recovery. It cannot be
//! discarded and reopened as a fresh cache on failure.

use super::{
    check_scope, Arc, DeadlineScope, Engine, EngineMemory, Instant, MidgeError, MidgeResult,
    OpenOptions, RecoveredEngine, RuntimeRecoveryMaterialization, RuntimeState,
    RuntimeStorageMaterialization, StartupAdmission, StartupAuthority, StartupStoragePath, Storage,
};
use crate::{
    engine::startup::streaming_recovery::{CloudRecoveryMemory, StartupWalReplay},
    runtime::{state::CloudStartup, StartupEvent},
};
use cntryl_midge_core::{common::OperationDeadline, io::Fs};
use cntryl_midge_durability::selection::{
    remote::{ControlStore, ReplayBudget, WalReadWindow},
    Genesis, Root,
};

mod admission;
pub(in crate::engine) use admission::resolve as resolve_cloud;
mod checkpoint;
#[cfg(test)]
mod tests;

pub(super) struct ConfiguredCloudStartup<'a> {
    pub opts: &'a OpenOptions,
    pub scope: Option<&'a DeadlineScope>,
    pub start: Instant,
}

fn cloud_deadline(scope: Option<&DeadlineScope>) -> OperationDeadline {
    // BlockingCloud caps each request independently. Only an explicit open
    // timeout bounds the sum of discovery, recovery and runtime admission.
    scope.map_or_else(OperationDeadline::unbounded, DeadlineScope::deadline)
}

fn with_read_cache(
    writer: cntryl_midge_durability::selection::remote::Writer,
    fs: &Arc<dyn Fs>,
    opts: &OpenOptions,
) -> cntryl_midge_durability::selection::remote::Writer {
    let share = opts.remote_block_cache_bytes();
    if share == 0 {
        return writer;
    }
    // The cache lock and the exact private selection are already held. If a
    // directory contains unrelated files the block cache leaves it intact.
    match cntryl_midge_storage::remote_block_cache::RemoteBlockCache::open(fs.clone(), share) {
        Ok(cache) => writer.with_read_cache(Arc::new(cache)),
        Err(error) => {
            tracing::warn!(%error, "remote SST block cache unavailable");
            writer
        }
    }
}

impl TryFrom<ConfiguredCloudStartup<'_>> for (Engine, Option<StartupAdmission>) {
    type Error = MidgeError;

    fn try_from(startup: ConfiguredCloudStartup<'_>) -> MidgeResult<Self> {
        let ConfiguredCloudStartup { opts, scope, start } = startup;
        check_scope(scope, "cloud provider admission")?;
        validate_options(opts)?;
        let deadline = cloud_deadline(scope);
        let admitted = super::super::timing::measure("storage_materialization", || {
            admission::resolve(opts, &deadline)
        })?;
        SelectedCloudStartup {
            opts,
            scope,
            start,
            fs: admitted.fs,
            store: &admitted.store,
        }
        .start_with_deadline(deadline, admitted.genesis)
    }
}

fn report_cleanup(opts: &OpenOptions, successful: bool) {
    if let Some(observer) = opts.startup_observer() {
        observer.observe(StartupEvent::CleanupFinished { successful });
    }
}

/// Announce a new grant, or release it if its caller has already given up.
fn admit_grant(
    acquired: admission::Acquired,
    cache_guard: cntryl_midge_durability::lease::LeaseGuard,
    opts: &OpenOptions,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<(
    admission::Acquired,
    cntryl_midge_durability::lease::LeaseGuard,
)> {
    if let Some(observer) = opts.startup_observer() {
        observer.observe(StartupEvent::LeaseAcquired {
            epoch: acquired.replay.root.epoch,
        });
    }
    let Err(error) = check_scope(scope, "cloud cache recovery") else {
        return Ok((acquired, cache_guard));
    };
    let deadline = OperationDeadline::from_budget(opts.storage_io_timeout());
    let cleanup = acquired.writer.abandon_before_admission(&deadline);
    drop((acquired.cache, cache_guard));
    report_cleanup(opts, cleanup.is_ok());
    Err(error)
}

fn validate_options(opts: &OpenOptions) -> MidgeResult<()> {
    if opts.assigned_writer.is_some() != opts.handoff_point.is_some()
        || (opts.assigned_writer.is_some() && opts.handoff.is_none())
    {
        return Err(MidgeError::InvalidArgument(
            "ordinary cloud recovery cannot accept a prepared replacement".into(),
        ));
    }
    Ok(())
}

fn acquire(
    store: &ControlStore,
    opts: &OpenOptions,
    fs: Arc<dyn Fs>,
    genesis: Option<Genesis>,
    budget: ReplayBudget<'_>,
    deadline: &OperationDeadline,
) -> MidgeResult<admission::Acquired> {
    use crate::engine::handoff::cloud;
    let Some((holder, epoch)) = opts.assigned_writer.as_ref() else {
        return admission::acquire(store, fs, genesis, budget, deadline);
    };
    if genesis.is_some() {
        return Err(MidgeError::Fenced(
            "assigned cloud database disappeared".into(),
        ));
    }
    let point = opts
        .handoff_point
        .as_ref()
        .ok_or_else(|| MidgeError::Fenced("missing handoff proof".into()))?;
    let target = cloud::target(holder)?;
    let offer = store.pending_handoff_with_window(
        target,
        budget.limits.max_frame_bytes,
        budget.window,
        deadline,
    )?;
    if offer.selected().epoch.checked_add(1) != Some(*epoch)
        || cloud::authority(offer.selected())? != point.authority
    {
        return Err(MidgeError::Fenced(
            "assigned cloud writer received a different cut".into(),
        ));
    }
    offer
        .accept_checkpoint_cache(fs, budget, deadline)
        .map(Into::into)
}

fn cache_path(opts: &OpenOptions) -> MidgeResult<&std::path::Path> {
    match opts.storage() {
        Storage::Cloud {
            local_cache_path, ..
        }
        | Storage::CloudSimulated {
            local_cache_path, ..
        } => Ok(local_cache_path),
        _ => Err(MidgeError::InvalidArgument("expected cloud storage".into())),
    }
}

// Acceptance extends the offered writer's reservations. Re-read that exact
// successor before installing any replayed rows.
fn verify_successor(
    store: &ControlStore,
    root: &Root,
    max_frame_bytes: usize,
    window: Option<&WalReadWindow>,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    let current = store
        .handoff_source_with_window(max_frame_bytes, window, deadline)
        .map_err(|error| match error {
            MidgeError::Timeout(_) | MidgeError::ResourceLimit(_) => error,
            _ => {
                MidgeError::RecoveryFailed(format!("unreadable assigned cloud selection: {error}"))
            }
        })?;
    if &current != root {
        return Err(MidgeError::RecoveryFailed(
            "assigned cloud selection changed".into(),
        ));
    }
    Ok(())
}

fn prepare_runtime(
    mut startup: CloudStartup<'_>,
    opts: &OpenOptions,
    store: &ControlStore,
    budget: ReplayBudget<'_>,
) -> MidgeResult<RuntimeState> {
    let grant = startup.writer.unadmitted_grant();
    let timeout = startup.timeout;
    let prepared = (|| {
        startup.writer = with_read_cache(startup.writer, &startup.fs, opts)
            .with_lease_loss_hook(opts.lease_loss_hook());
        if opts.assigned_writer.is_some() {
            verify_successor(
                store,
                &startup.replay.root,
                budget.limits.max_frame_bytes,
                budget.window,
                &startup.deadline,
            )?;
        }
        RuntimeState::try_from(startup)
    })();
    prepared.inspect_err(|_| {
        // The coordinator, if started, has stopped. The caller still holds
        // the private cache lock while the conditional expiry settles.
        let cleanup = grant.expire(&OperationDeadline::from_budget(timeout));
        report_cleanup(opts, cleanup.is_ok());
    })
}

pub(in crate::engine::startup) struct SelectedCloudStartup<'a> {
    pub opts: &'a OpenOptions,
    pub scope: Option<&'a DeadlineScope>,
    pub start: Instant,
    pub fs: Arc<dyn Fs>,
    pub store: &'a ControlStore,
}

impl TryFrom<SelectedCloudStartup<'_>> for (Engine, Option<StartupAdmission>) {
    type Error = MidgeError;

    fn try_from(startup: SelectedCloudStartup<'_>) -> MidgeResult<Self> {
        validate_options(startup.opts)?;
        let deadline = cloud_deadline(startup.scope);
        startup.start_with_deadline(deadline, None)
    }
}

impl SelectedCloudStartup<'_> {
    fn acquire_cache(
        &self,
        store: &ControlStore,
        genesis: Option<Genesis>,
        budget: ReplayBudget<'_>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(
        admission::Acquired,
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_storage::LocalStorageBudget,
    )> {
        check_scope(self.scope, "cloud cache acquisition")?;
        if self.opts.handoff.is_some() {
            cntryl_midge_core::failpoints::fail_point!("midge::handoff::before_private_cache_lock");
        }
        check_scope(self.scope, "cloud cache lock")?;
        let mut acquired = super::super::timing::measure("lease_acquisition", || {
            acquire(store, self.opts, self.fs.clone(), genesis, budget, deadline)
        })?;
        let prepared = (|| {
            let guard = acquired.writer.cache_guard(&acquired.cache, &self.fs)?;
            // Only the exclusive owner of this verified private cache may
            // discard transaction and ordered-query runs left by its predecessor.
            crate::runtime::transaction_spill::cleanup_orphaned_runs(self.fs.as_ref())?;
            check_scope(self.scope, "cloud orphaned spill cleanup")?;
            let storage = acquired.writer.attach_storage_budget(
                &mut acquired.cache,
                &self.fs,
                self.opts.working_storage_budget_bytes(),
                deadline,
            )?;
            Ok((guard, storage))
        })();
        match prepared {
            Ok((guard, storage)) => Ok((acquired, guard, storage)),
            Err(error) => {
                // The public open budget may already have expired. Keep the
                // cache claim until the new writer's remote release settles.
                let limit = OperationDeadline::from_budget(self.opts.storage_io_timeout());
                let cleanup = acquired.writer.abandon_before_admission(&limit);
                drop(acquired.cache);
                report_cleanup(self.opts, cleanup.is_ok());
                Err(error)
            }
        }
    }

    fn start_with_deadline(
        self,
        deadline: OperationDeadline,
        genesis: Option<Genesis>,
    ) -> MidgeResult<(Engine, Option<StartupAdmission>)> {
        let opts = self.opts;
        let scope = self.scope;
        check_scope(scope, "cloud startup entry")?;
        let local_cache_path = cache_path(opts)?;
        let memory = EngineMemory::new(opts);
        let timeout = opts.storage_io_timeout();
        let store = self
            .store
            .clone()
            .with_catalog_budget(&memory.compaction)
            .with_acquisition_scope(scope);
        let limits = StartupWalReplay::limits(opts);
        let recovery = CloudRecoveryMemory::new(opts, limits);
        let decode = genesis
            .is_none()
            .then(|| recovery.reserve_decode_window(limits))
            .transpose()?;
        let budget = ReplayBudget {
            memory: &recovery.budget,
            resident: (!opts.has_explicit_cloud_wal_recovery_memory())
                .then(|| memory.recovery_memtables()),
            limits,
            window: decode.as_ref(),
            working_bytes: opts.working_storage_budget_bytes(),
        };
        let (acquired, cache_guard, local_storage) =
            self.acquire_cache(&store, genesis, budget, &deadline)?;
        let (acquired, cache_guard) = admit_grant(acquired, cache_guard, opts, scope)?;
        let fs = self.fs;
        let admission::Acquired {
            writer,
            cache,
            replay,
            checkpoints,
        } = acquired;
        let epoch = replay.root.epoch;
        let startup = CloudStartup {
            db_path: local_cache_path,
            fs: fs.clone(),
            writer,
            cache,
            replay,
            memory: &memory,
            timeout,
            deadline,
        };
        let mut state = prepare_runtime(startup, opts, &store, budget)?;
        if let Some(plan) = checkpoints {
            super::super::timing::measure("checkpoint_replay", || {
                checkpoint::publish(
                    plan,
                    &mut state,
                    opts,
                    &recovery.checkpoint_pool(),
                    &memory,
                    scope,
                )
            })
            .inspect_err(|_| checkpoint::release_failed(&mut state, opts))?;
        }
        drop(decode);
        let mut runtime_config = RuntimeStorageMaterialization::cloud_writer_config(
            opts,
            epoch,
            opts.cloud_runtime_policy(),
            scope,
        );
        local_storage.configure_wal_control_headroom();
        runtime_config.local_storage = Some(local_storage);
        let recovered = RuntimeRecoveryMaterialization {
            recovered_sequence: state.applied_sequence,
            recovered_cf_metas: state.manifest.column_families.clone(),
            state,
            runtime_config,
            cloud_wal_recovery_memory: Some(recovery.snapshot(limits)),
        };
        let storage_path = StartupStoragePath {
            db_path: local_cache_path.to_path_buf(),
            memory_mode: false,
            root: fs,
        };
        let released = recovered.runtime_config.aborted_release.clone();
        RecoveredEngine {
            recovered,
            memory,
            storage_path,
            authority: StartupAuthority::CloudRuntime {
                cache_guard: Some(cache_guard),
            },
        }
        .start(opts, scope, self.start)
        .inspect_err(|_| {
            // The runtime and the private cache lock are gone by now.
            if let Some(&successful) = released.get() {
                report_cleanup(opts, successful);
            }
        })
    }
}
