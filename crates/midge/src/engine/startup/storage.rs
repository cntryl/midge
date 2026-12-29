use super::super::OpenOptions;
use super::{RuntimeStorageMaterialization, StartupLease, StartupStoragePath};
use crate::config::Storage;
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult};
use std::sync::Arc;

impl StartupLease {
    /// Acquire the primary lease with an epoch strictly above
    /// `minimum_epoch`, the highest writer epoch already durable in this
    /// engine's storage.
    pub(super) fn acquire(
        opts: &OpenOptions,
        path: &StartupStoragePath,
        minimum_epoch: u64,
    ) -> MidgeResult<Self> {
        Self::acquire_configured(opts, path, minimum_epoch, None)
    }

    pub(super) fn acquire_within(
        opts: &OpenOptions,
        path: &StartupStoragePath,
        minimum_epoch: u64,
        scope: &DeadlineScope,
    ) -> MidgeResult<Self> {
        scope.check("lease creation")?;
        Self::acquire_configured(opts, path, minimum_epoch, Some(scope))
    }

    fn acquire_configured(
        opts: &OpenOptions,
        path: &StartupStoragePath,
        minimum_epoch: u64,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let storage = opts.storage();
        let mut created =
            super::lease_selection::configured_lease(opts, &path.root, opts.storage_io_timeout())
                .map_err(|error| match MidgeError::from(error) {
                MidgeError::LeaseHeld(message) => MidgeError::LeaseHeld(message),
                MidgeError::LeaseUnavailable(message) => MidgeError::LeaseUnavailable(format!(
                    "failed to create lease for storage backend: {message}"
                )),
                other => other,
            })?;

        if let Some(config) = &opts.handoff {
            let (holder, epoch) = opts.assigned_writer.as_ref().map_or_else(
                || (config.new_identity(), None),
                |(holder, epoch)| (holder.clone(), Some(*epoch)),
            );
            Arc::get_mut(&mut created.lease)
                .expect("fresh lease")
                .configure_handoff(holder, epoch)?;
        }
        let mut acquired = Self::acquire_created(
            created.lease,
            created.validity,
            Some(storage),
            opts.lease_loss_hook(),
            minimum_epoch,
            scope,
            opts.storage_io_timeout(),
        )?;
        acquired.cleanup_observer = opts.startup_observer();
        Ok(acquired)
    }

    #[cfg(test)]
    pub(super) fn acquire_for_test(
        lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
        validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    ) -> MidgeResult<Self> {
        Self::acquire_created(
            lease,
            validity,
            None,
            None,
            0,
            None,
            cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        )
    }

    fn acquire_created(
        lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
        lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
        storage: Option<&Storage>,
        lease_loss_hook: Option<Arc<dyn Fn() + Send + Sync>>,
        minimum_epoch: u64,
        scope: Option<&DeadlineScope>,
        per_io_timeout: std::time::Duration,
    ) -> MidgeResult<Self> {
        let attempt = if let Some(scope) = scope {
            lease
                .clone()
                .try_acquire_with_minimum_epoch_within(minimum_epoch, scope)
        } else {
            lease.clone().try_acquire_with_minimum_epoch(minimum_epoch)
        };
        let lease_guard = match attempt {
            Ok(guard) => guard,
            Err(error) => {
                // The fresh timed attempt retains its original owner even if
                // CAS succeeded before sentinel/readback could return a guard.
                // An untimed attempt has already released its own lease.
                if scope.is_some() {
                    let _ = lease.release();
                }
                return Err(match error {
                    cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(message) => {
                        MidgeError::LeaseHeld(format!(
                        "another Midge instance is already running against this storage: {message}"
                    ))
                    }
                    // A store that did not answer in time is unavailable for
                    // acquisition, as before the timeout had its own variant.
                    cntryl_midge_durability::lease::LeaseError::Timeout(message)
                        if scope.is_some() =>
                    {
                        MidgeError::Timeout(message)
                    }
                    cntryl_midge_durability::lease::LeaseError::IoError(message)
                    | cntryl_midge_durability::lease::LeaseError::Timeout(message) => {
                        MidgeError::LeaseUnavailable(message)
                    }
                    cntryl_midge_durability::lease::LeaseError::RenewalFailed(message) => {
                        MidgeError::Fenced(message)
                    }
                    cntryl_midge_durability::lease::LeaseError::Indeterminate(message) => {
                        MidgeError::LeaseIndeterminate(message)
                    }
                    cntryl_midge_durability::lease::LeaseError::EpochExhausted => {
                        MidgeError::LeaseEpochExhausted
                    }
                    cntryl_midge_durability::lease::LeaseError::AlreadyAcquired(message) => {
                        MidgeError::Busy(message)
                    }
                    cntryl_midge_durability::lease::LeaseError::Internal(message) => {
                        MidgeError::Internal(message)
                    }
                });
            }
        };

        tracing::warn!(
            holder_id = %lease.holder_id(),
            storage = ?storage,
            epoch = lease.epoch(),
            minimum_epoch,
            "primary lease acquired - this instance is now the exclusive writer"
        );

        Self::start_acquired(
            lease,
            lease_guard,
            lease_validity,
            lease_loss_hook,
            scope,
            per_io_timeout,
        )
    }

    /// The guard is transferred once. Startup and the running engine renew
    /// the same lease that authorized the journal's active segment.
    pub(super) fn start_acquired(
        lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
        lease_guard: cntryl_midge_durability::lease::LeaseGuard,
        lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
        lease_loss_hook: Option<Arc<dyn Fn() + Send + Sync>>,
        scope: Option<&DeadlineScope>,
        per_io_timeout: std::time::Duration,
    ) -> MidgeResult<Self> {
        let writer_epoch = lease.epoch();
        let leader_store = lease.get_leader_store().map(|store| {
            scope.map_or_else(
                || store.clone(),
                |scope| {
                    cntryl_midge_durability::lease::scoped_leader_store(
                        store.clone(),
                        scope.clone(),
                        per_io_timeout,
                    )
                },
            )
        });
        let lease_healthy = Arc::new(std::sync::atomic::AtomicBool::new(true));

        let mut startup_lease = Self {
            lease,
            lease_guard: Some(lease_guard),
            writer_epoch,
            leader_store,
            lease_healthy,
            lease_validity,
            lease_heartbeat: None,
            cleanup_observer: None,
        };
        startup_lease.start_heartbeat(lease_loss_hook)?;
        startup_lease.ensure_healthy("immediately after lease acquisition")?;
        Ok(startup_lease)
    }

    fn runtime_lease_health(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.lease_healthy)
    }

    fn start_heartbeat(
        &mut self,
        lease_loss_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> MidgeResult<()> {
        let mut lease_heartbeat =
            cntryl_midge_durability::lease::LeaseHeartbeat::new_with_healthy_and_validity(
                Arc::clone(&self.lease),
                Arc::clone(&self.lease_healthy),
                self.lease_validity.as_ref().map(Arc::clone),
            );
        if let Some(hook) = lease_loss_hook {
            lease_heartbeat.set_loss_hook(hook);
        }
        lease_heartbeat.start();
        if !lease_heartbeat.is_healthy() {
            return Err(MidgeError::Fenced(
                "lease heartbeat failed immediately after start".to_string(),
            ));
        }

        self.lease_heartbeat = Some(lease_heartbeat);
        Ok(())
    }

    pub(super) fn ensure_healthy(&self, phase: &str) -> MidgeResult<()> {
        if let Some(validity) = &self.lease_validity {
            validity.remaining(self.writer_epoch).map_err(|error| {
                error.into_validation_error(&format!("startup monotonic lease validity {phase}"))
            })?;
        }
        if self
            .lease_healthy
            .load(std::sync::atomic::Ordering::Acquire)
        {
            Ok(())
        } else {
            Err(MidgeError::Fenced(format!(
                "primary lease became invalid {phase}"
            )))
        }
    }

    pub(super) fn take_heartbeat(
        &mut self,
    ) -> MidgeResult<cntryl_midge_durability::lease::LeaseHeartbeat> {
        self.lease_heartbeat.take().ok_or_else(|| {
            MidgeError::Internal("startup lease heartbeat was already transferred".to_string())
        })
    }
}

impl Drop for StartupLease {
    fn drop(&mut self) {
        if let Some(mut heartbeat) = self.lease_heartbeat.take() {
            heartbeat.stop();
        }
        if self.lease_guard.is_some() {
            let result = self.lease.release();
            if let Some(observer) = &self.cleanup_observer {
                observer.observe(crate::runtime::StartupEvent::CleanupFinished {
                    successful: result.is_ok(),
                });
            }
        }
    }
}

impl RuntimeStorageMaterialization {
    pub(super) fn cloud_writer_config(
        opts: &OpenOptions,
        writer_epoch: u64,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        maintenance: cntryl_midge_core::common::resource_budget::ResourceBudget,
        scope: Option<&DeadlineScope>,
    ) -> crate::runtime::RuntimeConfig {
        let metadata_publication_lock = crate::runtime::MetadataPublicationLock::default();
        metadata_publication_lock.configure_capture_memory(maintenance);
        crate::runtime::RuntimeConfig {
            write_backpressure: opts.write_backpressure().clone(),
            compaction_levels: opts.compaction_levels().clone(),
            ttl_clock: opts.ttl_clock(),
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
            storage_io_timeout: opts.storage_io_timeout(),
            runtime_response_timeout: opts.runtime_response_timeout(),
            startup_observer: opts.startup_observer(),
            startup_scope: scope.cloned(),
            shutdown_cloud_drain_timeout: opts.shutdown_cloud_drain_timeout(),
            cloud_runtime_policy,
            retry_policy: opts.retry_policy(),
            compression_policy: opts.compression_policy().clone(),
            block_cache_size: opts.block_cache_size(),
            block_cache_policy: opts.block_cache_policy_type(),
            target_sst_size: opts.target_sst_size(),
            compaction_memory_limit: opts.compaction_memory_pool_size(),
            compaction_concurrency: opts.compaction_concurrency(),
            flush_concurrency: opts.flush_concurrency(),
            memtable_apply_workers: opts.memtable_apply_workers(),
            max_replayable_txn_bytes: Some(
                super::streaming_recovery::StartupWalReplay::writer_max_txn_bytes(opts),
            ),
            flush_memory_limit: opts.flush_memory_limit(),
            l0_compaction_trigger: opts.l0_compaction_trigger(),
            background_compaction: opts.background_compaction_enabled(),
            writer_epoch,
            metadata_publication_lock,
            ..Default::default()
        }
    }

    pub(super) fn local_runtime_config(
        opts: &OpenOptions,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        memory: &crate::runtime::memory::EngineMemory,
        scope: Option<&DeadlineScope>,
    ) -> crate::runtime::RuntimeConfig {
        let batch_config = opts.wal_batch_config().unwrap_or_default();

        let metadata_publication_lock = crate::runtime::MetadataPublicationLock::default();
        metadata_publication_lock.configure_capture_memory(memory.compaction.clone());
        crate::runtime::RuntimeConfig {
            write_backpressure: opts.write_backpressure().clone(),
            compaction_levels: opts.compaction_levels().clone(),
            ttl_clock: opts.ttl_clock(),
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            wal_batch_config: batch_config,
            startup_observer: opts.startup_observer(),
            startup_scope: scope.cloned(),
            storage_io_timeout: opts.storage_io_timeout(),
            runtime_response_timeout: opts.runtime_response_timeout(),
            shutdown_cloud_drain_timeout: opts.shutdown_cloud_drain_timeout(),
            cloud_runtime_policy,
            retry_policy: opts.retry_policy(),
            compression_policy: opts.compression_policy().clone(),
            block_cache_size: opts.block_cache_size(),
            block_cache_policy: opts.block_cache_policy_type(),
            target_sst_size: opts.target_sst_size(),
            compaction_memory_limit: opts.compaction_memory_pool_size(),
            compaction_concurrency: opts.compaction_concurrency(),
            flush_concurrency: opts.flush_concurrency(),
            memtable_apply_workers: opts.memtable_apply_workers(),
            flush_memory_limit: opts.flush_memory_limit(),
            l0_compaction_trigger: opts.l0_compaction_trigger(),
            background_compaction: opts.background_compaction_enabled(),
            writer_epoch: startup_lease.writer_epoch,
            lease_healthy: Some(startup_lease.runtime_lease_health()),
            lease_validity: startup_lease.lease_validity.clone(),
            leader_store: startup_lease.leader_store.clone(),
            leader_holder_id: Some(startup_lease.lease.holder_id()),
            metadata_publication_lock,
            ..Default::default()
        }
    }
}

#[cfg(all(test, feature = "internal-testing"))]
mod shared_simulated_authority_tests {
    use crate::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use cntryl_midge_core::simulation::clock::SimulatedClock;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn should_bootstrap_host_simulated_cloud_without_treating_its_shared_store_as_cache(
    ) -> crate::MidgeResult<()> {
        // Arrange
        let directory = tempfile::tempdir()?;
        let options =
            OpenOptions::cloud_simulated(directory.path(), "shared", "bootstrap").build()?;
        // Act
        let mut engine = Engine::open(options)?;
        // Assert
        assert!(engine.get_column_family("default").is_some());
        engine.shutdown(Duration::from_secs(5))
    }

    #[test]
    fn should_transfer_shared_authority_when_a_simulated_owner_takes_over_a_cold_cache(
    ) -> crate::MidgeResult<()> {
        // Arrange
        let first_cache = tempfile::tempdir()?;
        let second_cache = tempfile::tempdir()?;
        let backend: Arc<dyn cntryl_midge_storage::cloud::CloudBackend> =
            Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
        let clock = SimulatedClock::new();
        let options = |path: &std::path::Path| {
            OpenOptions::cloud_simulated(path, "shared", "takeover")
                .object_store_for_testing(Arc::clone(&backend))
                .lease_clock_for_testing(Arc::new(clock.clone()))
                .lease_clock_skew_tolerance(Duration::ZERO)
                .build()
        };
        let mut predecessor = Engine::open(options(first_cache.path())?)?;
        let family = predecessor.create_column_family("preserved")?;
        let mut seed = predecessor.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        seed.put(b"seed".to_vec(), b"shared".to_vec(), None)?;
        seed.commit(WriteOptions::cloud_strict())?;
        predecessor.flush_cf(&family)?;
        let mut stale = predecessor.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        stale.put(b"stale".to_vec(), b"invalid".to_vec(), None)?;
        let epoch = |opts: &OpenOptions| -> crate::MidgeResult<u64> {
            let deadline =
                cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5));
            let admission = super::super::resolve_cloud(opts, &deadline)?;
            Ok(admission.store.read(&deadline)?.epoch)
        };
        let old_epoch = epoch(&options(first_cache.path())?)?;

        // Act
        // Both processes observe expiry under the configured zero-skew contract.
        clock.advance(Duration::from_secs(60));
        let mut successor = Engine::open(options(second_cache.path())?)?;
        let recovered = successor
            .get_column_family("preserved")
            .expect("shared DDL survives cold cache");
        let read = successor.begin_tx(recovered.id(), TransactionMode::ReadOnly)?;
        let value = read.get(b"seed")?;
        drop(read);
        let stale_result = stale.commit(WriteOptions::cloud_strict());

        // Assert
        assert!(epoch(&options(second_cache.path())?)? > old_epoch);
        assert_eq!(value.as_deref(), Some(b"shared".as_slice()));
        assert!(
            matches!(stale_result, Err(crate::MidgeError::Fenced(_))),
            "a stale cache must be fenced before any WAL effect: {stale_result:?}"
        );
        assert_eq!(
            successor
                .begin_tx(recovered.id(), TransactionMode::ReadOnly)?
                .get(b"stale")?,
            None
        );
        successor.shutdown(Duration::from_secs(5))?;
        let _ = predecessor.shutdown(Duration::from_secs(1));
        Ok(())
    }
}
