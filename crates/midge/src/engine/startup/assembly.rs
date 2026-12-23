use super::super::{lease_state::LeaseState, Engine, OpenOptions};
use super::{
    provider_kind, redact_endpoint_metadata, EngineStartup, FacadeAssembly,
    RuntimeRecoveryMaterialization, RuntimeStorageMaterialization, StartedRuntime, StartupLease,
    StartupStoragePath,
};
use crate::config::Storage;
use crate::engine::ingest;
use crate::runtime::Runtime;
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult};
use std::sync::Arc;

impl StartedRuntime {
    fn start(
        opts: &OpenOptions,
        mut recovered: RuntimeRecoveryMaterialization,
        memory: crate::runtime::memory::EngineMemory,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let recovered_sequence = recovered.recovered_sequence;
        let recovered_cf_metas = recovered.recovered_cf_metas;
        let (runtime_inst, _) = Runtime::new();
        recovered.state.limits.memtable_size_limit = opts.runtime_memtable_size_limit();
        recovered.state.limits.memtable_flush_threshold = opts.runtime_memtable_flush_threshold();
        recovered.state.limits.range_tombstone_flush_threshold = memory.reader_metadata_limit();
        memory.account_recovered_tables(&recovered.state)?;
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
        mut startup_lease: StartupLease,
        started: StartedRuntime,
        cache: Option<crate::engine::handoff::PrivateCache>,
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
        startup_lease.ensure_healthy("before engine assembly")?;

        for cf_meta in &started.recovered_cf_metas {
            if cf_meta.id != 0 && cf_meta.deleted_at.is_none() {
                let coordinator = Arc::new(ingest::IngestCoordinator::new(cf_meta.id));
                ingest_coordinators.insert(cf_meta.id, coordinator);
            }
        }

        startup_lease.ensure_healthy("before transferring engine ownership")?;
        if startup_lease.lease_guard.is_none() {
            return Err(MidgeError::Internal(
                "startup lease guard was already transferred".into(),
            ));
        }
        let lease_heartbeat = startup_lease.take_heartbeat()?;
        let lease = Arc::clone(&startup_lease.lease);
        let lease_guard = startup_lease.lease_guard.take().ok_or_else(|| {
            MidgeError::Internal("startup lease guard was already transferred".to_string())
        })?;
        let lease_guard = if let Some(cache) = cache {
            // The normal shutdown/reaper retains the cache through its last
            // storage effect, including when the Engine was simply dropped.
            cntryl_midge_durability::lease::LeaseGuard::new(move || {
                drop(lease_guard);
                drop(cache);
            })
        } else {
            lease_guard
        };

        let hybrid_storage = started.runtime_handle.storage_budget.clone();
        // Only cloud recovery bounds the replay memory of one transaction.
        let batch_replay_limit = matches!(
            opts.storage(),
            Storage::Cloud { .. } | Storage::CloudSimulated { .. }
        )
        .then(|| super::streaming_recovery::StartupWalReplay::writer_max_txn_bytes(opts));
        let transaction_memory_pool = Arc::new(
            crate::runtime::transaction_spill::TransactionMemoryPool::with_budget(
                started.memory.transactions.clone(),
                started.memory.transaction_spill.clone(),
                opts.local_storage_budget_bytes(),
            )
            .with_batch_replay_limit(batch_replay_limit),
        );
        #[cfg(feature = "otel")]
        Self::attach_otel(opts, &started.runtime_handle, &transaction_memory_pool);

        let root_host_directory = storage_path
            .root
            .host_addressing()
            .map(|addressing| addressing.root.to_path_buf());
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
            } else {
                root_host_directory
            },
            sequence: Arc::new(std::sync::atomic::AtomicU64::new(
                started.recovered_sequence,
            )),
            next_snapshot_id: std::sync::atomic::AtomicU64::new(1),
            lease_state: LeaseState::new(lease, lease_guard, lease_heartbeat, hybrid_storage),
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
        let memory = crate::runtime::memory::EngineMemory::new(opts);
        Self::trace_open(opts);
        let mut storage_path = StartupStoragePath::resolve(opts)?;
        check_scope(scope, "storage path preparation")?;
        let cache = crate::engine::handoff::PrivateCache::reserve(opts, &storage_path.root)?;
        check_scope(scope, "private cache reservation")?;

        let minimum_epoch = super::timing::measure("lease_epoch_floor", || {
            if let Some(scope) = scope {
                super::epoch_floor::StartupEpochFloor::discover_within(opts, &storage_path, scope)
            } else {
                super::epoch_floor::StartupEpochFloor::discover(opts, &storage_path)
            }
        })?;
        check_scope(scope, "lease epoch discovery")?;
        let startup_lease = super::timing::measure("lease_acquisition", || {
            if let Some(scope) = scope {
                StartupLease::acquire_within(opts, &storage_path, minimum_epoch, scope)
            } else {
                StartupLease::acquire(opts, &storage_path, minimum_epoch)
            }
        })?;
        if let Some(observer) = opts.startup_observer() {
            observer.observe(crate::runtime::StartupEvent::LeaseAcquired {
                epoch: startup_lease.writer_epoch,
            });
        }
        check_scope(scope, "lease acquisition")?;
        crate::engine::handoff::recovery::verify_activation(
            opts,
            &storage_path.root,
            startup_lease.leader_store.as_deref(),
            scope,
        )?;
        storage_path.detect_database()?;
        if storage_path.held_database {
            crate::runtime::transaction_spill::cleanup_orphaned_runs(storage_path.root.as_ref())?;
        }
        check_scope(scope, "orphaned spill cleanup")?;
        let materialized = super::timing::measure("storage_materialization", || {
            RuntimeStorageMaterialization::materialize_scoped(
                opts,
                &storage_path,
                &startup_lease,
                &memory,
                scope,
            )
        })?;
        check_scope(scope, "storage materialization")?;
        let recovery_span = tracing::info_span!(
            "midge.recovery",
            error.type = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        let recovered = recovery_span.in_scope(|| {
            super::timing::measure("replay_and_repair", || {
                if let Some(scope) = scope {
                    RuntimeRecoveryMaterialization::replay_and_repair_within(
                        materialized,
                        storage_path.held_database,
                        opts.recovery_policy(),
                        scope,
                    )
                } else {
                    RuntimeRecoveryMaterialization::replay_and_repair(
                        materialized,
                        storage_path.held_database,
                        opts.recovery_policy(),
                    )
                }
            })
        });
        cntryl_midge_core::telemetry::spans::record_result(&recovery_span, &recovered);
        let recovered = recovered?;
        check_scope(scope, "replay and repair")?;
        startup_lease.ensure_healthy("before runtime creation")?;
        let started = super::timing::measure("runtime_start", || {
            StartedRuntime::start(opts, recovered, memory, scope)
        })?;
        check_scope(scope, "runtime preparation")?;
        let admission = started.admission.clone();
        let engine = FacadeAssembly::assemble(opts, storage_path, startup_lease, started, cache)?;
        if admission.is_none() {
            tracing::info!(
                db_path = %engine.db_path.display(),
                open_ms = start.elapsed().as_secs_f64() * 1000.0,
                "engine open completed"
            );
        }
        Ok((engine, admission))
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
