use super::super::{lease_state::LeaseState, Engine, OpenOptions};
use super::{
    provider_kind, redact_endpoint_metadata, EngineStartup, FacadeAssembly,
    RuntimeRecoveryMaterialization, RuntimeStorageMaterialization, StartedRuntime, StartupLease,
    StartupStoragePath,
};
use crate::config::Storage;
use crate::engine::ingest;
use crate::runtime::{
    memory::EngineMemory, state::LocalStartup, Runtime, RuntimeState, StartupAdmission,
};
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult};
use cntryl_midge_durability::lease::LeaseGuard;
use cntryl_midge_durability::selection::local;
use std::sync::Arc;
use std::time::Instant;

mod authority;
mod selected_cloud;
use authority::StartupAuthority;
pub(in crate::engine) use selected_cloud::resolve_cloud;

#[cfg(test)]
mod selected_tests;

/// Runtime startup owns the recovered state and its writer until both pass
/// the same lease checks and transfer to the engine.
struct RecoveredEngine {
    recovered: RuntimeRecoveryMaterialization,
    memory: EngineMemory,
    storage_path: StartupStoragePath,
    // Drop the recovered runtime and its workers before the cache guard.
    authority: StartupAuthority,
}

impl RecoveredEngine {
    fn start(
        mut self,
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
        start: Instant,
    ) -> MidgeResult<(Engine, Option<StartupAdmission>)> {
        check_scope(scope, "runtime creation")?;
        self.authority
            .before_start(&self.recovered, &self.storage_path)?;
        let started = super::timing::measure("runtime_start", || {
            StartedRuntime::start(opts, self.recovered, self.memory, scope)
        })?;
        check_scope(scope, "runtime preparation")?;
        let admission = started.admission.clone();
        let engine =
            FacadeAssembly::assemble(opts, self.storage_path, &mut self.authority, started)?;
        if admission.is_none() {
            tracing::info!(
                db_path = %engine.db_path.display(),
                open_ms = start.elapsed().as_secs_f64() * 1000.0,
                "engine open completed"
            );
        }
        Ok((engine, admission))
    }
}

/// Renew a local lease from the moment it is acquired. Dropping the result
/// releases it, so an open that fails later leaves nothing behind.
fn keep_local_lease(
    opts: &OpenOptions,
    scope: Option<&DeadlineScope>,
    lease: std::sync::Arc<cntryl_midge_durability::lease::FileSystemLease>,
    guard: cntryl_midge_durability::lease::LeaseGuard,
) -> MidgeResult<StartupLease> {
    let validity = lease.lease_validity();
    let mut kept = StartupLease::start_acquired(
        lease,
        guard,
        Some(validity),
        opts.lease_loss_hook(),
        scope,
        opts.storage_io_timeout(),
    )?;
    kept.cleanup_observer = opts.startup_observer();
    if let Some(observer) = opts.startup_observer() {
        observer.observe(crate::runtime::StartupEvent::LeaseAcquired {
            epoch: kept.writer_epoch,
        });
    }
    Ok(kept)
}

/// A checked local claim supplies both the journal and the runtime lease.
/// The optional admission gate belongs to the existing timed startup worker.
pub(super) struct SelectedLocalStartup<'a> {
    pub opts: &'a OpenOptions,
    pub scope: Option<&'a DeadlineScope>,
    pub start: Instant,
}

impl TryFrom<SelectedLocalStartup<'_>> for (Engine, Option<StartupAdmission>) {
    type Error = MidgeError;

    fn try_from(startup: SelectedLocalStartup<'_>) -> MidgeResult<Self> {
        let SelectedLocalStartup { opts, scope, start } = startup;
        check_scope(scope, "local startup entry")?;
        let memory = EngineMemory::new(opts);
        let storage_path = super::timing::measure("storage_materialization", || {
            StartupStoragePath::resolve_selected_local(opts, scope)
        })?;
        let timeout = opts.storage_io_timeout();
        let options = local::LeaseOptions {
            ttl: opts.lease_ttl(),
            clock_skew_tolerance: opts.lease_clock_skew_tolerance(),
            clock: opts.lease_clock(),
            storage_io_timeout: timeout,
        };
        let local::OpenedWriter {
            owner,
            mut journal,
            recovered,
            keeper: startup_lease,
        } = local::open_writer(
            storage_path.root.clone(),
            memory.recovery_memtables(),
            options,
            scope,
            opts.handoff.as_ref().map(|config| local::Deployment {
                generation: config.generation(),
                assigned: opts
                    .assigned_writer
                    .as_ref()
                    .map(|(name, epoch)| (name.as_str(), *epoch)),
            }),
            Some(super::StartupWalReplay::limits(opts)),
            |lease, guard| {
                let kept = keep_local_lease(opts, scope, lease, guard)?;
                crate::engine::handoff::recovery::verify_activation(
                    opts,
                    &storage_path.root,
                    scope,
                )?;
                Ok(kept)
            },
        )?;
        check_scope(scope, "local journal acquisition")?;
        let recovered = recovered.finish(
            &mut journal,
            memory.recovery_memtables(),
            &memory.flush,
            opts.compression_policy(),
            scope,
        )?;
        crate::runtime::transaction_spill::cleanup_orphaned_runs(storage_path.root.as_ref())?;
        check_scope(scope, "orphaned spill cleanup")?;
        let startup = LocalStartup {
            db_path: &storage_path.db_path,
            fs: storage_path.root.clone(),
            owner,
            memory: &memory.wal,
            timeout: scope.map_or(timeout, |scope| scope.clamp(timeout)),
        };
        let state = RuntimeState::from_local_journal(startup, journal, recovered, Some(&memory))?;
        if state.writer_epoch != startup_lease.writer_epoch {
            return Err(MidgeError::Fenced(
                "local lease and WAL epochs differ".into(),
            ));
        }
        let runtime_config = RuntimeStorageMaterialization::local_runtime_config(
            opts,
            &startup_lease,
            opts.cloud_runtime_policy(),
            &memory,
            scope,
        );
        let recovered = RuntimeRecoveryMaterialization {
            recovered_sequence: state.applied_sequence,
            recovered_cf_metas: state.manifest.column_families.clone(),
            state,
            runtime_config,
            cloud_wal_recovery_memory: None,
        };
        check_scope(scope, "local recovery completion")?;
        RecoveredEngine {
            recovered,
            memory,
            storage_path,
            authority: StartupAuthority::Facade {
                lease: Box::new(startup_lease),
            },
        }
        .start(opts, scope, start)
    }
}

impl StartedRuntime {
    fn start(
        opts: &OpenOptions,
        mut recovered: RuntimeRecoveryMaterialization,
        memory: crate::runtime::memory::EngineMemory,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let recovered_sequence = recovered.recovered_sequence;
        let recovered_cf_metas = recovered.recovered_cf_metas;
        let local_storage = recovered.runtime_config.local_storage.clone();
        let max_replayable_txn_bytes = recovered.runtime_config.max_replayable_txn_bytes;
        let (runtime_inst, _) = Runtime::new();
        recovered.state.limits.memtable_size_limit = opts.runtime_memtable_size_limit();
        recovered.state.limits.memtable_flush_threshold = opts.runtime_memtable_flush_threshold();
        recovered.state.limits.range_tombstone_flush_threshold = memory.reader_metadata_limit();
        // Selected WAL replay already charged each memtable as it grew.
        if !recovered.state.manifest.is_selected() {
            memory.account_recovered_tables(&recovered.state)?;
        }
        recovered.state.memory = Some(memory.clone());
        if let Some(storage) = &recovered.runtime_config.hybrid_storage {
            storage.finish_startup_maintenance_memory(memory.compaction.clone());
            let lock = &mut recovered.runtime_config.metadata_publication_lock;
            *lock = lock.with_phase_memory(memory.compaction.clone());
        }
        #[cfg(feature = "internal-testing")]
        let metadata_accounting = recovered.state.checkpoint_metrics();
        let (runtime, runtime_handle, admission) = if let Some(scope) = scope {
            let (runtime, handle, admission) = runtime_inst.prepare_with_config(
                recovered.state,
                recovered.runtime_config,
                scope.clone(),
            )?;
            (runtime, handle, Some(admission))
        } else {
            let (runtime, handle) =
                runtime_inst.start_with_config(recovered.state, recovered.runtime_config)?;
            (runtime, handle, None)
        };

        Ok(Self {
            memory,
            max_replayable_txn_bytes,
            local_storage,
            #[cfg(feature = "internal-testing")]
            metadata_accounting,
            runtime,
            runtime_handle,
            recovered_sequence,
            recovered_cf_metas,
            admission,
            cloud_wal_recovery_memory: recovered.cloud_wal_recovery_memory,
        })
    }
}

impl FacadeAssembly {
    /// Point this engine's OpenTelemetry instruments at the host's meter.
    #[cfg(feature = "otel")]
    fn attach_otel(
        opts: &OpenOptions,
        handle: &crate::runtime::RuntimeHandle,
        write_buffer: &Arc<crate::runtime::transaction_spill::TransactionMemoryPool>,
    ) {
        handle
            .diagnostics
            .memory_pools()
            .register_write_buffer(write_buffer);
        crate::otel::attach(opts.otel_meter(), &handle.diagnostics);
        crate::otel::attach_runtime_gauges(
            opts.otel_meter(),
            &handle.diagnostics,
            &handle.write_admission,
            &handle.snapshot_cache,
            &handle.pending_cloud_uploads,
        );
    }

    fn assemble(
        opts: &OpenOptions,
        storage_path: StartupStoragePath,
        authority: &mut StartupAuthority,
        started: StartedRuntime,
    ) -> MidgeResult<Engine> {
        let ingest_coordinators = dashmap::DashMap::new();
        let default_coordinator = Arc::new(ingest::IngestCoordinator::new(0));
        ingest_coordinators.insert(0, default_coordinator);

        if let Some(point) = &opts.handoff_point {
            let families = crate::engine::handoff::recovery::families(&started.runtime_handle);
            if started.recovered_sequence < point.sequence || families != point.families {
                return Err(MidgeError::RecoveryFailed(format!(
                    "handoff requires sequence {} and family catalog {}, recovered {} and {families}",
                    point.sequence, point.families, started.recovered_sequence
                )));
            }
        }
        authority.ensure_healthy(&started.runtime_handle, "before engine assembly")?;

        for cf_meta in &started.recovered_cf_metas {
            if cf_meta.id != 0 && cf_meta.deleted_at.is_none() {
                let coordinator = Arc::new(ingest::IngestCoordinator::new(cf_meta.id));
                ingest_coordinators.insert(cf_meta.id, coordinator);
            }
        }

        // The facade and WAL writer enforce the same limit selected at recovery.
        let transaction_memory_pool = Arc::new(
            crate::runtime::transaction_spill::TransactionMemoryPool::with_budget(
                started.memory.transactions.clone(),
                started.memory.transaction_spill.clone(),
                opts.working_storage_budget_bytes(),
            )
            .with_local_storage(started.local_storage)
            .with_batch_replay_limit(started.max_replayable_txn_bytes),
        );
        #[cfg(feature = "otel")]
        Self::attach_otel(opts, &started.runtime_handle, &transaction_memory_pool);

        let root_host_directory = storage_path
            .root
            .host_addressing()
            .map(|addressing| addressing.root.to_path_buf());
        let lease_state = authority.transfer(&started.runtime_handle)?;
        Ok(Engine {
            handoff: None,
            #[cfg(feature = "internal-testing")]
            metadata_accounting: started.metadata_accounting,
            runtime: Some(started.runtime),
            runtime_handle: started.runtime_handle,
            cloud_wal_recovery_memory: started.cloud_wal_recovery_memory,
            db_path: storage_path.db_path,
            root: storage_path.root,
            memory_mode: storage_path.memory_mode,
            cloud_mode: matches!(
                opts.storage(),
                Storage::Cloud { .. } | Storage::CloudSimulated { .. }
            ),
            simulated_cloud_mode: matches!(opts.storage(), Storage::CloudSimulated { .. }),
            backup_source: if opts.injected_object_store().is_some() {
                None
            } else if matches!(opts.storage(), Storage::CloudSimulated { .. }) {
                // The simulator serves shared objects beside the private cache.
                root_host_directory.and_then(|cache| cache.parent().map(std::path::Path::to_owned))
            } else {
                root_host_directory
            },
            next_snapshot_id: std::sync::atomic::AtomicU64::new(1),
            lease_state,
            ingest_coordinators,
            transaction_memory_pool,
            ttl_clock: opts.ttl_clock(),
            drop_transaction_wait_timeout: opts.drop_transaction_wait_timeout(),
        })
    }
}

impl EngineStartup {
    pub(crate) fn open_owned(opts: OpenOptions) -> MidgeResult<Engine> {
        if let Some(budget) = opts.open_timeout() {
            super::deadline::open(opts, budget)
        } else {
            Self::open(&opts)
        }
    }

    pub(crate) fn open(opts: &OpenOptions) -> MidgeResult<Engine> {
        if let Some(budget) = opts.open_timeout() {
            return super::deadline::open(opts.clone(), budget);
        }
        super::timing::measure("open", || {
            Self::open_profiled(opts, None, std::time::Instant::now()).map(|(engine, _)| engine)
        })
    }

    pub(super) fn prepare_within(
        opts: &OpenOptions,
        scope: &DeadlineScope,
        start: std::time::Instant,
    ) -> MidgeResult<super::deadline::PreparedEngine> {
        let (engine, admission) = super::timing::measure("open_preparation", || {
            Self::open_profiled(opts, Some(scope), start)
        })?;
        Ok(super::deadline::PreparedEngine {
            engine,
            admission: admission.expect("timed startup always prepares an admission gate"),
        })
    }

    fn open_profiled(
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
        start: std::time::Instant,
    ) -> MidgeResult<(Engine, Option<crate::runtime::StartupAdmission>)> {
        check_scope(scope, "startup entry")?;
        Self::trace_open(opts);
        match opts.storage() {
            Storage::Local { .. } => SelectedLocalStartup { opts, scope, start }.try_into(),
            Storage::Cloud { .. } | Storage::CloudSimulated { .. } => {
                selected_cloud::ConfiguredCloudStartup { opts, scope, start }.try_into()
            }
            Storage::InMemory => Self::open_in_memory(opts, scope, start),
        }
    }

    fn open_in_memory(
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
        start: Instant,
    ) -> MidgeResult<(Engine, Option<StartupAdmission>)> {
        let memory = EngineMemory::new(opts);
        let storage_path = super::timing::measure("storage_materialization", || {
            StartupStoragePath::resolve_scoped(opts, scope)
        })?;
        let lease = match scope {
            Some(scope) => StartupLease::acquire_within(opts, &storage_path, 0, scope)?,
            None => StartupLease::acquire(opts, &storage_path, 0)?,
        };
        if let Some(observer) = opts.startup_observer() {
            observer.observe(crate::runtime::StartupEvent::LeaseAcquired {
                epoch: lease.writer_epoch,
            });
        }
        check_scope(scope, "memory engine initialization")?;
        let state = RuntimeState::in_memory(
            &storage_path.db_path,
            storage_path.root.clone(),
            lease.writer_epoch,
            scope,
        )?;
        let runtime_config = RuntimeStorageMaterialization::local_runtime_config(
            opts,
            &lease,
            opts.cloud_runtime_policy(),
            &memory,
            scope,
        );
        RecoveredEngine {
            recovered: RuntimeRecoveryMaterialization {
                recovered_sequence: state.applied_sequence,
                recovered_cf_metas: state.manifest.column_families.clone(),
                state,
                runtime_config,
                cloud_wal_recovery_memory: None,
            },
            memory,
            storage_path,
            authority: StartupAuthority::Facade {
                lease: Box::new(lease),
            },
        }
        .start(opts, scope, start)
    }

    pub(super) fn trace_open(opts: &OpenOptions) {
        if let Storage::Cloud { topology, .. } = opts.storage() {
            if topology.wal() == topology.sst() && topology.wal() == topology.control() {
                let endpoint = topology.wal().provider().endpoint().map_or_else(
                    || "<provider-default>".to_string(),
                    redact_endpoint_metadata,
                );
                tracing::debug!(
                    storage = "cloud",
                    provider = provider_kind(topology.wal().provider()),
                    endpoint = %endpoint,
                    credentials = "[REDACTED]",
                    "opening midge engine"
                );
                return;
            }
            let wal_endpoint = topology.wal().provider().endpoint().map_or_else(
                || "<provider-default>".to_string(),
                redact_endpoint_metadata,
            );
            let sst_endpoint = topology.sst().provider().endpoint().map_or_else(
                || "<provider-default>".to_string(),
                redact_endpoint_metadata,
            );
            let control_endpoint = topology.control().provider().endpoint().map_or_else(
                || "<provider-default>".to_string(),
                redact_endpoint_metadata,
            );
            tracing::debug!(
                storage = "cloud",
                wal_provider = provider_kind(topology.wal().provider()),
                wal_endpoint = %wal_endpoint,
                sst_provider = provider_kind(topology.sst().provider()),
                sst_endpoint = %sst_endpoint,
                control_provider = provider_kind(topology.control().provider()),
                control_endpoint = %control_endpoint,
                credentials = "[REDACTED]",
                "opening midge engine"
            );
        } else {
            tracing::debug!(storage = ?opts.storage(), "opening midge engine");
        }
    }
}

fn check_scope(scope: Option<&DeadlineScope>, context: &str) -> MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check(context))
}
