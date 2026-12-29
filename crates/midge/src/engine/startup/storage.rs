use super::super::OpenOptions;
use super::{
    CloudStartupRecovery, RuntimeState, RuntimeStorageMaterialization, StartupLease,
    StartupStoragePath,
};
use crate::config::Storage;
use crate::runtime::ddl::DdlLeaseAuthority;
use crate::runtime::hybrid_persistence::{CloudMetadataMirrorAuthority, CloudPersistence};
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::RecoveryPolicy;
use std::sync::Arc;

struct CloudClassStores {
    wal: Arc<cntryl_midge_storage::cloud::CloudStorage>,
    sst: Arc<cntryl_midge_storage::cloud::CloudStorage>,
    metadata: Arc<cntryl_midge_storage::cloud::CloudStorage>,
}

/// Topology-specific resources after the lease, DDL and WAL catalog fences.
/// The simulator uses its shared store for WAL and SST inventory. Providers
/// supply a distinct SST store for restoration and metadata bootstrap.
struct FencedCloudRecovery {
    wal: Arc<dyn cntryl_midge_storage::StorageBackend>,
    metadata: Arc<cntryl_midge_storage::cloud::CloudStorage>,
    sst_for_restore: Option<Arc<cntryl_midge_storage::cloud::CloudStorage>>,
    sst_inventory: Arc<dyn cntryl_midge_storage::inventory::ObjectInventory>,
    shared_store_directory: Option<&'static str>,
    hybrid: Arc<cntryl_midge_storage::HybridStorage>,
    events: crossbeam::channel::Receiver<cntryl_midge_storage::StorageEvent>,
    sst_read_fs: Arc<dyn cntryl_midge_core::io::Fs>,
    remote_block_cache: Option<Arc<cntryl_midge_storage::remote_block_cache::RemoteBlockCache>>,
    catalog: crate::runtime::hybrid_persistence::AdmittedCatalog,
    limits: cntryl_midge_durability::wal::recovery::streaming::StreamingReplayLimits,
    memory: super::streaming_recovery::CloudRecoveryMemory,
}

#[derive(Clone, Copy)]
struct CloudWalRecoveryMetadata<'a> {
    catalog: &'a cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    hydrated_generation: Option<cntryl_midge_durability::lease::SharedGenerationId>,
    memory: &'a super::streaming_recovery::CloudRecoveryMemory,
    limits: cntryl_midge_durability::wal::recovery::streaming::StreamingReplayLimits,
}

/// Local budgets below this are entirely working space: the remote block cache
/// only appears when a quarter of the budget leaves the WAL, spill, flush and
/// staging ledger with room for the transactions it already admitted.
const REMOTE_BLOCK_CACHE_MIN_BUDGET: u64 = 32 * 1024 * 1024;

/// The share of the local storage budget that caches remote SST ranges (#938).
/// It is carved out before WAL, spill, flush and staging admission, so the
/// cache can never take space those need; small budgets get no cache.
pub(crate) fn remote_block_cache_share(local_budget_bytes: u64) -> u64 {
    if local_budget_bytes < REMOTE_BLOCK_CACHE_MIN_BUDGET {
        0
    } else {
        local_budget_bytes / 4
    }
}

fn remote_block_cache(
    local_budget_bytes: u64,
    path: &StartupStoragePath,
) -> Option<Arc<cntryl_midge_storage::remote_block_cache::RemoteBlockCache>> {
    let share = remote_block_cache_share(local_budget_bytes);
    if share == 0 {
        return None;
    }
    // Leave a pre-existing directory alone even if its files look like
    // cache entries. Reopens also check each name before cleanup (#1390).
    let cache_dir =
        cntryl_midge_core::io::FsPath::new(cntryl_midge_storage::remote_block_cache::CACHE_DIR);
    if !path.held_database && !matches!(path.root.exists(&cache_dir), Ok(false)) {
        tracing::warn!(
            path = %cache_dir.0.as_str(),
            "remote SST block cache disabled: the new cache directory already holds its name"
        );
        return None;
    }
    match cntryl_midge_storage::remote_block_cache::RemoteBlockCache::open(
        Arc::clone(&path.root),
        share,
    ) {
        Ok(cache) => Some(Arc::new(cache)),
        Err(error) => {
            // Advisory: a database without the cache works, it just pays
            // provider requests per miss.
            tracing::warn!(%error, "remote SST block cache unavailable");
            None
        }
    }
}

/// The SST read view over `backend` and the disk cache it serves from, which
/// recovery keeps so a rebuilt view stays cached.
fn remote_sst_read_fs(
    opts: &OpenOptions,
    path: &StartupStoragePath,
    backend: Arc<dyn cntryl_midge_storage::StorageBackend>,
    scope: Option<&DeadlineScope>,
) -> (
    Arc<dyn cntryl_midge_core::io::Fs>,
    Option<Arc<cntryl_midge_storage::remote_block_cache::RemoteBlockCache>>,
) {
    let cache = remote_block_cache(
        opts.simulated_cloud_local_storage_budget_bytes()
            .unwrap_or_else(|| opts.local_storage_budget_bytes()),
        path,
    );
    let mut remote = cntryl_midge_storage::remote_sst::RemoteSstFs::new(
        Arc::clone(&path.root),
        backend,
        opts.storage_io_timeout(),
    );
    if let Some(cache) = &cache {
        remote = remote.with_block_cache(Arc::clone(cache));
    }
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(remote);
    let fs = scope.map_or_else(
        || Arc::clone(&fs),
        |scope| cntryl_midge_core::io::scope_fs(Arc::clone(&fs), scope.clone()),
    );
    (fs, cache)
}

fn scope_cloud_store(
    store: Arc<cntryl_midge_storage::cloud::CloudStorage>,
    scope: Option<&DeadlineScope>,
) -> Arc<cntryl_midge_storage::cloud::CloudStorage> {
    if let Some(scope) = scope {
        Arc::new(store.with_startup_scope(scope.clone()))
    } else {
        store
    }
}

fn check_startup_scope(scope: Option<&DeadlineScope>, context: &str) -> MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check(context))
}

pub(super) fn reconcile_cloud_format_before_mutations(
    metadata_storage: &cntryl_midge_storage::cloud::CloudStorage,
    store: &dyn cntryl_midge_durability::lease::LeaderStore,
    holder_id: &str,
    epoch: u64,
    timeout: std::time::Duration,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    let deadline = scope.map_or_else(
        || cntryl_midge_core::common::OperationDeadline::from_budget(timeout.saturating_mul(16)),
        DeadlineScope::deadline,
    );
    super::cloud_format_upgrade::reconcile_cloud_format_gate(
        metadata_storage,
        store,
        holder_id,
        epoch,
        &deadline,
    )
    .map(|_| ())
}

fn hydrate_metadata(
    storage: &cntryl_midge_storage::cloud::CloudStorage,
    authority: &dyn cntryl_midge_durability::lease::LeaderStore,
    path: &StartupStoragePath,
    retired_by: cntryl_midge_durability::lease::SharedGenerationId,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<Option<cntryl_midge_durability::lease::SharedGenerationId>> {
    let scope = scope.cloned().unwrap_or_else(|| {
        DeadlineScope::new(cntryl_midge_core::common::OperationDeadline::from_budget(
            storage.callback_timeout().saturating_mul(16),
        ))
    });
    CloudStartupRecovery::hydrate_cloud_metadata_prepared(
        storage,
        authority,
        &path.root,
        &path.db_path,
        path.prepared.as_deref(),
        retired_by,
        &scope,
    )
}

fn initialize_startup_state(
    opts: &OpenOptions,
    path: &StartupStoragePath,
    wal: crate::runtime::state::RecoveryWal,
    wal_fence: Option<crate::runtime::wal_history::WalHistoryFence>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<RuntimeState> {
    check_startup_scope(scope, "local recovery initialization")?;
    // A cloud cache may be empty, its catalog names the WAL; memory has none.
    let local = !matches!(wal, crate::runtime::state::RecoveryWal::Deferred(_));
    let lost_wal = local
        && !path.memory_mode
        && super::lost_wal::admit(
            &scope.map_or_else(
                || Arc::clone(&path.root),
                |scope| cntryl_midge_core::io::scope_fs(Arc::clone(&path.root), scope.clone()),
            ),
            &path.db_path,
            opts.recovery_policy(),
        )?;
    let mut state = RuntimeState::recover(
        &path.db_path,
        path.memory_mode,
        Arc::clone(&path.root),
        opts.recovery_policy(),
        wal,
        wal_fence,
        scope,
    )?;
    if lost_wal {
        state.mark_opened_in_salvage_mode();
        state.mark_persistence_anomaly();
    }
    Ok(state)
}

/// The WAL history of a cloud cache: its ledger, opened after sweeping the
/// files it does not name, or the WAL directory a new one starts in. The
/// FORMAT marker comes first, as in local recovery: a WAL file without it
/// reads as state of an unknown format.
fn load_cloud_wal_history(
    path: &StartupStoragePath,
    writer_epoch: u64,
    fence: &crate::runtime::wal_history::WalHistoryFence,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<crate::runtime::cloud_startup::CacheHistory> {
    // Bounded by the startup deadline, like local recovery; the scope stops
    // bounding once startup completes.
    let root = &scope.map_or_else(
        || Arc::clone(&path.root),
        |scope| cntryl_midge_core::io::scope_fs(Arc::clone(&path.root), scope.clone()),
    );
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(root, &path.db_path)?;
    let wal = cntryl_midge_core::io::subdirectory(
        Arc::clone(root),
        cntryl_midge_durability::wal::WAL_DIR,
    );
    Ok(
        match crate::runtime::wal_history::WalHistory::load_with_fence(
            Arc::clone(&wal),
            writer_epoch,
            fence,
        )? {
            Some(history) => crate::runtime::cloud_startup::CacheHistory::Existing(history),
            None => crate::runtime::cloud_startup::CacheHistory::Fresh(wal),
        },
    )
}

/// Plan cloud WAL recovery over the cache's ledger, then make the history
/// writes continue in durable: a new cache starts one linked to the
/// catalog's head, a cache behind the catalog rebases onto it, and salvage
/// sets aside what it does not replay. Returns the plan and replay view,
/// and that history.
fn recover_cloud_wal(
    opts: &OpenOptions,
    storage_path: &StartupStoragePath,
    backend: &Arc<dyn cntryl_midge_storage::StorageBackend>,
    storage: &Arc<cntryl_midge_storage::HybridStorage>,
    metadata: CloudWalRecoveryMetadata<'_>,
    lease: &StartupLease,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<(
    crate::runtime::cloud_startup::streaming_wal_plan::StreamingCloudWalRecovery,
    crate::runtime::wal_history::WalHistory,
)> {
    let catalog = metadata.catalog;
    let hydrated = metadata
        .hydrated_generation
        .unwrap_or(cntryl_midge_durability::lease::SharedGenerationId::NONE);
    if hydrated < catalog.retired_by() {
        return Err(MidgeError::Corruption(
            "hydrated metadata predates authoritative WAL retirement".into(),
        ));
    }
    let limits = metadata.limits;
    let wal_fence = lease.wal_history_fence(opts.storage_io_timeout())?;
    let cache = load_cloud_wal_history(storage_path, lease.writer_epoch, &wal_fence, scope)?;
    let ledger = match &cache {
        // The predecessor sealed its final WAL to the confirmed catalog. A
        // replacement's private suffix can belong to a prior, crashed writer.
        crate::runtime::cloud_startup::CacheHistory::Existing(history)
            if opts.assigned_writer.is_none()
                && !crate::engine::handoff::PrivateCache::excludes_epoch(
                    storage_path.root.as_ref(),
                    history.ledger().newest_epoch(),
                )? =>
        {
            Some(history.ledger())
        }
        _ => None,
    };
    let _decode_memory = if catalog.entries().is_empty() && ledger.is_none() {
        None
    } else {
        Some(
            metadata
                .memory
                .reserve_decode_window(limits, ledger.is_some())?,
        )
    };
    let streaming = super::timing::measure("wal_plan", || {
        build_wal_plan(
            storage_path,
            ledger,
            backend,
            catalog,
            opts.recovery_policy(),
            opts.storage_io_timeout(),
            super::streaming_recovery::StartupWalReplay::read_window(opts, limits),
            limits,
            scope,
            !opts.has_explicit_cloud_wal_recovery_memory(),
        )
    })?;
    let history = commit_wal_plan(
        &streaming.plan,
        &CloudPersistence::new(Arc::clone(storage)),
        lease,
        catalog,
        cache,
        Some(&wal_fence),
        scope,
    )?;
    Ok((streaming, history))
}

#[allow(clippy::too_many_arguments)]
fn build_wal_plan(
    path: &StartupStoragePath,
    ledger: Option<&cntryl_midge_durability::wal::ledger::WalLedger>,
    remote: &Arc<dyn cntryl_midge_storage::StorageBackend>,
    catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    policy: RecoveryPolicy,
    timeout: std::time::Duration,
    read_window: usize,
    limits: cntryl_midge_durability::wal::recovery::streaming::StreamingReplayLimits,
    scope: Option<&DeadlineScope>,
    use_prepared_probes: bool,
) -> MidgeResult<crate::runtime::cloud_startup::streaming_wal_plan::StreamingCloudWalRecovery> {
    use crate::runtime::cloud_startup::streaming_wal_plan::StreamingCloudWalRecovery;
    let scope = scope
        .cloned()
        .unwrap_or_else(|| DeadlineScope::new(OperationDeadline::unbounded()));
    let prepared = match path.prepared.as_deref().filter(|_| use_prepared_probes) {
        Some(crate::runtime::prepared_recovery::PreparedRecovery::Cloud { wal, .. }) => Some(wal),
        _ => None,
    };
    StreamingCloudWalRecovery::build_prepared(
        &path.root,
        ledger,
        remote,
        catalog,
        policy,
        timeout,
        read_window,
        limits,
        &scope,
        prepared,
    )
}

fn commit_wal_plan(
    plan: &cntryl_midge_durability::wal::planner::RecoveryPlan,
    persistence: &CloudPersistence,
    lease: &StartupLease,
    catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    cache: crate::runtime::cloud_startup::CacheHistory,
    wal_fence: Option<&crate::runtime::wal_history::WalHistoryFence>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<crate::runtime::wal_history::WalHistory> {
    let unbounded;
    let scope = if let Some(scope) = scope {
        scope
    } else {
        unbounded = DeadlineScope::new(cntryl_midge_core::common::OperationDeadline::unbounded());
        &unbounded
    };
    crate::runtime::cloud_startup::commit_recovery_plan_within(
        plan,
        persistence,
        lease.writer_epoch,
        catalog,
        cache,
        wal_fence,
        &|| lease.ensure_healthy("during WAL salvage set aside"),
        scope,
    )
}

fn recovered_cloud_wal_config(
    mut config: crate::runtime::RuntimeConfig,
    catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    plan: &cntryl_midge_durability::wal::planner::RecoveryPlan,
) -> crate::runtime::RuntimeConfig {
    config.recovered_cloud_wal_anchor_sequence = catalog.anchor().last_seq;
    config.recovered_cloud_wal_entries = catalog
        .entries()
        .iter()
        .filter(|entry| plan.remote_segments.contains_key(&entry.id()))
        .map(|entry| (entry.id(), entry.clone()))
        .collect();
    config.recovered_cloud_wal_segments = plan.remote_max_sequences();
    config.recovered_local_wal_segments = plan.local_max_sequences();
    config
}

fn provider_ddl_authority(lease: &StartupLease) -> MidgeResult<DdlLeaseAuthority> {
    Ok(DdlLeaseAuthority {
        store: lease.leader_store.clone().ok_or_else(|| {
            MidgeError::Internal("cloud metadata startup requires a leader store".into())
        })?,
        holder_id: lease.lease.holder_id(),
        writer_epoch: lease.writer_epoch,
    })
}

impl StartupLease {
    fn reconcile_cloud_format(
        &self,
        storage: &cntryl_midge_storage::cloud::CloudStorage,
        timeout: std::time::Duration,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<()> {
        let authority = provider_ddl_authority(self)?;
        reconcile_cloud_format_before_mutations(
            storage,
            authority.store.as_ref(),
            &authority.holder_id,
            authority.writer_epoch,
            timeout,
            scope,
        )
    }

    fn wal_history_fence(
        &self,
        timeout: std::time::Duration,
    ) -> MidgeResult<crate::runtime::wal_history::WalHistoryFence> {
        let store = self.leader_store.clone().ok_or_else(|| {
            MidgeError::Internal("WAL history startup requires a leader store".into())
        })?;
        Ok(crate::runtime::wal_history::WalHistoryFence::new(
            store,
            self.lease.holder_id(),
            self.writer_epoch,
            timeout,
        ))
    }
}

fn fence_provider_ddl(
    storage: &cntryl_midge_storage::HybridStorage,
    lease: &StartupLease,
    timeout: std::time::Duration,
) -> MidgeResult<()> {
    fence_provider_ddl_within(
        storage,
        lease,
        &cntryl_midge_core::common::OperationDeadline::from_budget(timeout),
    )
}

fn fence_provider_ddl_within(
    storage: &cntryl_midge_storage::HybridStorage,
    lease: &StartupLease,
    deadline: &cntryl_midge_core::common::OperationDeadline,
) -> MidgeResult<()> {
    lease.install_storage_write_authority(storage)?;
    let authority = provider_ddl_authority(lease)?;
    crate::runtime::ddl::fence_remote_registry_on_startup(storage, &authority, deadline)?;
    lease.ensure_healthy("after cloud DDL registry fencing")
}

fn fence_cloud_ddl_scoped(
    opts: &OpenOptions,
    storage: &cntryl_midge_storage::HybridStorage,
    lease: &StartupLease,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    if let Some(scope) = scope {
        fence_provider_ddl_within(storage, lease, &scope.deadline())
    } else {
        fence_provider_ddl(storage, lease, opts.storage_io_timeout())
    }
}

fn require_empty_local_cache_for_cloud_bootstrap(
    path: &StartupStoragePath,
    shared_store_directory: Option<&str>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    let mut directories = vec![String::new()];
    while let Some(directory) = directories.pop() {
        check_startup_scope(scope, "bootstrap cache discovery")?;
        let entries = path
            .root
            .list_dir(&cntryl_midge_core::io::FsPath::new(directory.as_str()))
            .map_err(|error| MidgeError::Io(error.into_io()))?;
        for entry in entries {
            check_startup_scope(scope, "bootstrap cache entry")?;
            if directory.is_empty()
                && !entry.is_dir
                && entry.name == crate::engine::handoff::PRIVATE_CACHE_LOCK
                && path
                    .root
                    .metadata(&cntryl_midge_core::io::FsPath::new(&entry.name))
                    .map_err(cntryl_midge_core::io::FsError::into_midge)?
                    .len
                    == 0
            {
                continue;
            }
            if directory.is_empty()
                && entry.is_dir
                && shared_store_directory == Some(entry.name.as_str())
            {
                continue;
            }
            let child = if directory.is_empty() {
                entry.name
            } else {
                format!("{directory}/{}", entry.name)
            };
            if entry.is_dir {
                directories.push(child);
            } else {
                return Err(MidgeError::RecoveryFailed(format!(
                    "local cache '{}' contains state without a committed cloud metadata generation",
                    path.db_path.join(child).display()
                )));
            }
        }
    }
    Ok(())
}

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

    fn prepare_wal_catalog(
        &self,
        storage: &Arc<cntryl_midge_storage::HybridStorage>,
    ) -> MidgeResult<crate::runtime::hybrid_persistence::AdmittedCatalog> {
        let catalog = CloudPersistence::new(Arc::clone(storage))
            .fence_cloud_wal_catalog(self.writer_epoch)?;
        self.ensure_healthy("after cloud WAL catalog fencing")?;
        Ok(catalog)
    }

    fn prepare_wal_catalog_within(
        &self,
        storage: &Arc<cntryl_midge_storage::HybridStorage>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<crate::runtime::hybrid_persistence::AdmittedCatalog> {
        if let Some(scope) = scope {
            scope.check("cloud WAL catalog fencing")?;
            let catalog = CloudPersistence::new(Arc::clone(storage))
                .fence_cloud_wal_catalog_within(self.writer_epoch, &scope.deadline())?;
            self.ensure_healthy("after cloud WAL catalog fencing")?;
            scope.check("cloud WAL catalog fencing")?;
            Ok(catalog)
        } else {
            self.prepare_wal_catalog(storage)
        }
    }

    fn fence_recovery_stores(
        &self,
        opts: &OpenOptions,
        storage: &Arc<cntryl_midge_storage::HybridStorage>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<crate::runtime::hybrid_persistence::AdmittedCatalog> {
        let Some(scope) = scope.filter(|_| opts.assigned_writer.is_some()) else {
            fence_cloud_ddl_scoped(opts, storage, self, scope)?;
            return self.prepare_wal_catalog_within(storage, scope);
        };
        // Both authorities are independent CAS objects. The successor already
        // owns its lease and must finish both fences before recovery can start.
        self.install_storage_write_authority(storage)?;
        let authority = provider_ddl_authority(self)?;
        let gate = cntryl_midge_core::failpoints::worker_gate();
        std::thread::scope(|threads| {
            let ddl = std::thread::Builder::new()
                .name("midge-handoff-ddl-fence".into())
                .spawn_scoped(threads, move || {
                    gate.run(|| {
                        crate::runtime::ddl::fence_remote_registry_on_startup(
                            storage,
                            &authority,
                            &scope.deadline(),
                        )
                    })
                })?;
            let catalog = self.prepare_wal_catalog_within(storage, Some(scope));
            ddl.join()
                .map_err(|_| MidgeError::Internal("DDL fencing worker panicked".into()))??;
            self.ensure_healthy("after handoff recovery fencing")?;
            catalog
        })
    }

    fn install_storage_write_authority(
        &self,
        storage: &cntryl_midge_storage::HybridStorage,
    ) -> MidgeResult<()> {
        let validity = self.lease_validity.clone();
        let healthy = Arc::clone(&self.lease_healthy);
        let epoch = self.writer_epoch;
        storage.configure_write_authority(Arc::new(move || {
            if let Some(validity) = &validity {
                validity.remaining(epoch).map_err(|error| {
                    error.into_validation_error("storage mutation monotonic lease validity")
                })?;
            }
            if healthy.load(std::sync::atomic::Ordering::Acquire) {
                Ok(())
            } else {
                Err(MidgeError::Fenced(
                    "storage mutation lost writer authority".into(),
                ))
            }
        }))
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
    /// Publish the empty provider generation from isolated scratch before
    /// creating any local cache metadata. A failed upload or lease CAS then
    /// leaves the cache reusable, while a committed CAS hydrates on retry.
    #[cfg(test)]
    pub(super) fn bootstrap_provider_metadata_if_uncommitted(
        metadata_storage: &cntryl_midge_storage::cloud::CloudStorage,
        sst_storage: &cntryl_midge_storage::cloud::CloudStorage,
        hybrid_storage: &cntryl_midge_storage::HybridStorage,
        authority: &DdlLeaseAuthority,
        wal_catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
        db_path: &std::path::Path,
        timeout: std::time::Duration,
    ) -> MidgeResult<()> {
        Self::bootstrap_provider_metadata_scoped(
            metadata_storage,
            sst_storage,
            hybrid_storage,
            authority,
            wal_catalog,
            &StartupStoragePath {
                prepared: None,
                db_path: db_path.to_path_buf(),
                memory_mode: false,
                root: cntryl_midge_core::io::real::test_root(db_path),
                held_database: false,
            },
            timeout,
            None,
            None,
        )
        .map(|_| ())
    }

    fn bootstrap_staging_fs() -> MidgeResult<Arc<dyn cntryl_midge_core::io::Fs>> {
        // In-memory staging keeps failed first opens retryable independently
        // of temporary-directory permissions and local cache authority.
        let staging_fs: Arc<dyn cntryl_midge_core::io::Fs> =
            Arc::new(cntryl_midge_core::io::MockFs::new());
        cntryl_midge_core::io::staging::stage_bytes(
            &staging_fs,
            &cntryl_midge_core::io::FsPath::new("FORMAT.tmp"),
            &cntryl_midge_core::io::FsPath::new(cntryl_midge_durability::metadata::files::FORMAT),
            &cntryl_midge_durability::metadata::format::current_format_marker_bytes(),
            MidgeError::RecoveryFailed,
        )?;
        cntryl_midge_durability::metadata::store::ManifestStore::new_with_accounting(
            Arc::clone(&staging_fs),
            cntryl_midge_durability::metadata::accounting::Owner::new(),
            cntryl_midge_durability::metadata::accounting::Medium::MemoryOnly,
        )
        .save_snapshot_for(
            cntryl_midge_durability::metadata::accounting::Origin::Bootstrap,
            &cntryl_midge_durability::metadata::Manifest::default(),
        )?;
        Ok(staging_fs)
    }

    #[allow(clippy::too_many_arguments)]
    fn bootstrap_provider_metadata_scoped(
        metadata_storage: &cntryl_midge_storage::cloud::CloudStorage,
        sst_storage: &cntryl_midge_storage::cloud::CloudStorage,
        hybrid_storage: &cntryl_midge_storage::HybridStorage,
        authority: &DdlLeaseAuthority,
        wal_catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
        path: &StartupStoragePath,
        timeout: std::time::Duration,
        shared_store_directory: Option<&str>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Option<cntryl_midge_durability::lease::SharedGenerationId>> {
        check_startup_scope(scope, "cloud metadata bootstrap")?;
        let leader_store = authority.store.as_ref();
        // Hydration selects the authoritative pointer and rechecks it after staging.
        // An uncommitted pointer still requires proof that local and remote state are empty.
        let generation = hydrate_metadata(
            metadata_storage,
            leader_store,
            path,
            wal_catalog.retired_by(),
            scope,
        )?;
        if generation.is_some() {
            return Ok(generation);
        }
        require_empty_local_cache_for_cloud_bootstrap(path, shared_store_directory, scope)?;
        // A catalog that ever published or set anything aside holds history,
        // even with every entry retired (#844).
        if !wal_catalog.is_pristine() {
            return Err(MidgeError::RecoveryFailed(
                "cannot bootstrap empty cloud metadata over existing WAL state".into(),
            ));
        }
        let deadline = scope.map_or_else(
            || OperationDeadline::from_budget(timeout.saturating_mul(16)),
            DeadlineScope::deadline,
        );
        crate::runtime::ddl::require_empty_registry_for_metadata_bootstrap(
            hybrid_storage,
            authority,
            &deadline,
        )?;
        if !cntryl_midge_storage::cloud::BlockingCloud::new(sst_storage, &deadline)
            .list(cntryl_midge_core::cloud_layout::CloudObjectLayout::SST_PREFIX)?
            .is_empty()
        {
            return Err(MidgeError::RecoveryFailed(
                "cannot bootstrap empty cloud metadata over existing SST objects".into(),
            ));
        }

        let staging_fs = Self::bootstrap_staging_fs()?;
        let publication_lock = crate::runtime::MetadataPublicationLock::default();
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(
            crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
                cloud: metadata_storage,
                fs: staging_fs.as_ref(),
                publication_lock: &publication_lock,
                lock_wait_budget: timeout,
                deadline: &deadline,
                authority: CloudMetadataMirrorAuthority {
                    store: leader_store,
                    holder_id: &authority.holder_id,
                    writer_epoch: authority.writer_epoch,
                },
            },
            |deadline| authority.validate(deadline),
        )?;

        hydrate_metadata(
            metadata_storage,
            leader_store,
            path,
            wal_catalog.retired_by(),
            scope,
        )
    }

    fn build_cloud_class_stores(
        opts: &OpenOptions,
        topology: &cntryl_midge_storage::config::CloudStorageTopology,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<CloudClassStores> {
        let stores = crate::engine::handoff::recovery::CloudStores::provider(opts, topology)?;
        let wal = scope_cloud_store(Arc::clone(&stores.wal), scope);
        let sst = scope_cloud_store(Arc::clone(&stores.sst), scope);
        let metadata = scope_cloud_store(Arc::clone(&stores.control), scope);
        CloudStartupRecovery::reject_cloud_wal_without_catalog(wal.as_ref(), scope)?;
        Ok(CloudClassStores { wal, sst, metadata })
    }

    #[cfg(test)]
    pub(super) fn materialize(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
    ) -> MidgeResult<Self> {
        let memory = crate::runtime::memory::EngineMemory::new(opts);
        Self::materialize_scoped(opts, storage_path, startup_lease, &memory, None)
    }

    pub(super) fn materialize_scoped(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
        memory: &crate::runtime::memory::EngineMemory,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        check_startup_scope(scope, "storage materialization")?;
        let cloud_runtime_policy = opts.cloud_runtime_policy();

        match opts.storage() {
            Storage::CloudSimulated { .. } => Self::materialize_simulated_cloud(
                opts,
                storage_path,
                startup_lease,
                cloud_runtime_policy,
                scope,
            ),
            Storage::Cloud { topology, .. } => Self::materialize_cloud(
                opts,
                storage_path,
                startup_lease,
                cloud_runtime_policy,
                topology,
                scope,
            ),
            _ => Self::materialize_local(
                opts,
                storage_path,
                startup_lease,
                cloud_runtime_policy,
                memory,
                scope,
            ),
        }
    }

    fn cloud_runtime_config(
        opts: &OpenOptions,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        memory: &super::streaming_recovery::CloudRecoveryMemory,
        scope: Option<&DeadlineScope>,
    ) -> crate::runtime::RuntimeConfig {
        crate::runtime::RuntimeConfig {
            lease_healthy: Some(startup_lease.runtime_lease_health()),
            lease_validity: startup_lease.lease_validity.clone(),
            leader_store: startup_lease.leader_store.clone(),
            leader_holder_id: Some(startup_lease.lease.holder_id()),
            ..Self::cloud_writer_config(
                opts,
                startup_lease.writer_epoch,
                cloud_runtime_policy,
                memory.maintenance_pool(),
                scope,
            )
        }
    }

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
            startup_sst_probes: opts.startup_sst_probes(),
            flush_memory_limit: opts.flush_memory_limit(),
            l0_compaction_trigger: opts.l0_compaction_trigger(),
            background_compaction: opts.background_compaction_enabled(),
            writer_epoch,
            metadata_publication_lock,
            ..Default::default()
        }
    }

    fn build_simulated_cloud_stores(
        opts: &OpenOptions,
        store: &Arc<dyn cntryl_midge_storage::inventory::ObjectStore>,
    ) -> cntryl_midge_storage::simulated::SimulatedCloudStores {
        let cloud = cntryl_midge_storage::simulated::build_simulated_cloud_stores(
            Arc::clone(store),
            opts.simulated_cloud_local_storage_budget_bytes(),
        );
        let budget = opts
            .simulated_cloud_local_storage_budget_bytes()
            .unwrap_or_else(|| opts.local_storage_budget_bytes());
        // The remote block cache holds its share outside this ledger (#938).
        cloud
            .hybrid_storage
            .enable_ephemeral_sst_cache(budget - remote_block_cache_share(budget));
        cloud
    }

    fn simulated_metadata_storage(
        opts: &OpenOptions,
        store: &Arc<dyn cntryl_midge_storage::inventory::ObjectStore>,
        startup_lease: &StartupLease,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Arc<cntryl_midge_storage::cloud::CloudStorage>> {
        let storage = cntryl_midge_storage::cloud::CloudStorage::from_object_store(
            Arc::clone(store),
            opts.storage_io_timeout(),
        );
        startup_lease.reconcile_cloud_format(&storage, opts.storage_io_timeout(), scope)?;
        Ok(Arc::new(storage))
    }

    fn materialize_simulated_cloud(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let location = cntryl_midge_storage::simulated::SimulatedCloud::locate(
            storage_path.root.as_ref(),
            opts.injected_object_store(),
            opts.storage_io_timeout(),
        )?;
        let store = location.open()?;
        let cloud = Self::build_simulated_cloud_stores(opts, &store);
        let metadata_storage =
            Self::simulated_metadata_storage(opts, &store, startup_lease, scope)?;
        let backend: Arc<dyn cntryl_midge_storage::StorageBackend> = Arc::clone(&store) as _;
        let (sst_read_fs, remote_block_cache) =
            remote_sst_read_fs(opts, storage_path, Arc::clone(&backend), scope);
        CloudStartupRecovery::reject_cloud_wal_without_catalog(store.as_ref(), scope)?;
        let limits = super::streaming_recovery::StartupWalReplay::limits(opts);
        let recovery_memory = super::streaming_recovery::CloudRecoveryMemory::new(opts, limits);
        cloud
            .hybrid_storage
            .bind_maintenance_memory(recovery_memory.maintenance_pool());
        let wal_catalog =
            startup_lease.fence_recovery_stores(opts, &cloud.hybrid_storage, scope)?;

        Self::finish_cloud_recovery(
            opts,
            storage_path,
            startup_lease,
            cloud_runtime_policy,
            scope,
            FencedCloudRecovery {
                wal: backend,
                metadata: metadata_storage,
                sst_for_restore: None,
                sst_inventory: store as _,
                shared_store_directory: location.cache_root_exclusion(),
                hybrid: cloud.hybrid_storage,
                events: cloud.events,
                sst_read_fs,
                remote_block_cache,
                catalog: wal_catalog,
                limits,
                memory: recovery_memory,
            },
        )
    }

    fn finish_cloud_recovery(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        scope: Option<&DeadlineScope>,
        stores: FencedCloudRecovery,
    ) -> MidgeResult<Self> {
        let authority = provider_ddl_authority(startup_lease)?;
        let hydrated_generation = Self::bootstrap_provider_metadata_scoped(
            &stores.metadata,
            stores
                .sst_for_restore
                .as_deref()
                .unwrap_or(&stores.metadata),
            &stores.hybrid,
            &authority,
            &stores.catalog,
            storage_path,
            opts.storage_io_timeout(),
            stores.shared_store_directory,
            scope,
        )?;
        let (streaming, history) = recover_cloud_wal(
            opts,
            storage_path,
            &stores.wal,
            &stores.hybrid,
            CloudWalRecoveryMetadata {
                catalog: &stores.catalog,
                hydrated_generation,
                memory: &stores.memory,
                limits: stores.limits,
            },
            startup_lease,
            scope,
        )?;
        let plan = streaming.plan;
        let mut state = initialize_startup_state(
            opts,
            storage_path,
            crate::runtime::state::RecoveryWal::Deferred(history),
            None,
            scope,
        )?;
        if plan.opened_in_salvage_mode {
            state.mark_opened_in_salvage_mode();
            state.mark_persistence_anomaly();
        }

        let runtime_config = crate::runtime::RuntimeConfig {
            hybrid_storage: Some(stores.hybrid),
            cloud_metadata_storage: Some(Arc::clone(&stores.metadata)),
            provider_ddl_fencing: true,
            sst_read_fs: Some(stores.sst_read_fs),
            hybrid_storage_events: Some(stores.events),
            max_replayable_txn_bytes: Some(
                super::streaming_recovery::StartupWalReplay::writer_max_txn_bytes(opts),
            ),
            ..Self::cloud_runtime_config(
                opts,
                startup_lease,
                cloud_runtime_policy,
                &stores.memory,
                scope,
            )
        };
        Ok(Self {
            state,
            runtime_config: recovered_cloud_wal_config(runtime_config, &stores.catalog, &plan),
            sst_inventory: Some(stores.sst_inventory),
            cloud_storage_for_restore: stores.sst_for_restore,
            cloud_metadata_storage_for_mirror: Some(stores.metadata),
            remote_block_cache: stores.remote_block_cache,
            streaming_wal: Some(super::streaming_recovery::StartupWalReplay {
                fs: streaming.fs,
                segments: streaming.segments,
                limits: stores.limits,
                sequence_floor: plan.max_unreplayed_sequence,
                substituted_wal: super::streaming_recovery::SubstitutedWal::from_plan(
                    &plan,
                    &stores.catalog,
                ),
                scope: scope.cloned(),
                local: None,
                memory: Some(stores.memory),
            }),
        })
    }

    fn build_hybrid_storage(
        opts: &OpenOptions,
        wal_storage: &Arc<cntryl_midge_storage::cloud::CloudStorage>,
        sst_storage: &Arc<cntryl_midge_storage::cloud::CloudStorage>,
        metadata_storage: &Arc<cntryl_midge_storage::cloud::CloudStorage>,
    ) -> (
        Arc<cntryl_midge_storage::HybridStorage>,
        crossbeam::channel::Receiver<cntryl_midge_storage::StorageEvent>,
    ) {
        let wal_backend: Arc<dyn cntryl_midge_storage::StorageBackend> = wal_storage.clone();
        let sst_backend: Arc<dyn cntryl_midge_storage::StorageBackend> = sst_storage.clone();
        let control_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
            metadata_storage.clone();

        let (tx, rx) = crossbeam::channel::bounded::<cntryl_midge_storage::StorageEvent>(
            cntryl_midge_storage::hybrid::backend::HYBRID_STORAGE_EVENT_CHANNEL_CAPACITY,
        );
        let retry = opts.cloud_write_policy_value().transient_retry;
        for storage in [wal_storage, sst_storage, metadata_storage] {
            storage.set_retry_policy(retry);
        }
        let mut hybrid_storage =
            cntryl_midge_storage::HybridStorage::new_with_class_stores_upload_policy_and_event_sender(
                wal_backend,
                sst_backend,
                control_backend,
                tx,
                opts.storage_io_timeout(),
                opts.cloud_write_policy_value(),
            );
        hybrid_storage.set_immutable_retry_policy(retry);
        let hybrid_storage = Arc::new(hybrid_storage);
        hybrid_storage
            .configure_object_inventories(wal_storage.clone(), sst_storage.clone())
            .expect("fresh provider storage has no inventory owner");
        // The remote block cache holds its share outside this ledger (#938).
        let budget = opts.local_storage_budget_bytes();
        let working_bytes = budget - remote_block_cache_share(budget);
        hybrid_storage.enable_ephemeral_sst_cache(working_bytes);
        // Leave a WAL growth turn available while rewrites hold staging.
        let seal_target = opts.cloud_runtime_policy().wal_seal.min_segment_bytes;
        hybrid_storage.set_compaction_wal_headroom(
            (working_bytes / 8).min(seal_target.max(64 * 1024) as u64),
        );
        (hybrid_storage, rx)
    }

    fn build_provider_sst_read_fs(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        sst_storage: &Arc<cntryl_midge_storage::cloud::CloudStorage>,
    ) -> (
        Arc<dyn cntryl_midge_core::io::Fs>,
        Option<Arc<cntryl_midge_storage::remote_block_cache::RemoteBlockCache>>,
    ) {
        let cache = remote_block_cache(opts.local_storage_budget_bytes(), storage_path);
        let mut remote = cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            Arc::clone(&storage_path.root),
            sst_storage.clone(),
            opts.storage_io_timeout(),
        );
        if let Some(cache) = &cache {
            remote = remote.with_block_cache(Arc::clone(cache));
        }
        (Arc::new(remote), cache)
    }

    fn materialize_cloud(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        topology: &cntryl_midge_storage::config::CloudStorageTopology,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let stores = Self::build_cloud_class_stores(opts, topology, scope)?;
        let wal_storage = stores.wal;
        let sst_storage = stores.sst;
        let metadata_storage = stores.metadata;

        let (hybrid_storage, rx) =
            Self::build_hybrid_storage(opts, &wal_storage, &sst_storage, &metadata_storage);
        let limits = super::streaming_recovery::StartupWalReplay::limits(opts);
        let recovery_memory = super::streaming_recovery::CloudRecoveryMemory::new(opts, limits);
        hybrid_storage.bind_maintenance_memory(recovery_memory.maintenance_pool());
        startup_lease.reconcile_cloud_format(
            &metadata_storage,
            opts.storage_io_timeout(),
            scope,
        )?;
        let wal_catalog = startup_lease.fence_recovery_stores(opts, &hybrid_storage, scope)?;
        let (sst_read_fs, remote_block_cache) =
            Self::build_provider_sst_read_fs(opts, storage_path, &sst_storage);
        let sst_read_fs = scope.map_or_else(
            || sst_read_fs.clone(),
            |scope| cntryl_midge_core::io::scope_fs(sst_read_fs.clone(), scope.clone()),
        );

        Self::finish_cloud_recovery(
            opts,
            storage_path,
            startup_lease,
            cloud_runtime_policy,
            scope,
            FencedCloudRecovery {
                wal: wal_storage,
                metadata: metadata_storage,
                sst_inventory: sst_storage.clone(),
                sst_for_restore: Some(sst_storage),
                shared_store_directory: None,
                hybrid: hybrid_storage,
                events: rx,
                sst_read_fs,
                remote_block_cache,
                catalog: wal_catalog,
                limits,
                memory: recovery_memory,
            },
        )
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

    fn materialize_local(
        opts: &OpenOptions,
        storage_path: &StartupStoragePath,
        startup_lease: &StartupLease,
        cloud_runtime_policy: crate::runtime::CloudRuntimePolicy,
        memory: &crate::runtime::memory::EngineMemory,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let runtime_config =
            Self::local_runtime_config(opts, startup_lease, cloud_runtime_policy, memory, scope);

        let wal_fence = if storage_path.memory_mode {
            None
        } else {
            Some(startup_lease.wal_history_fence(opts.storage_io_timeout())?)
        };
        let recovery = if wal_fence.is_some() {
            let prepared = match storage_path.prepared.as_deref() {
                Some(crate::runtime::prepared_recovery::PreparedRecovery::Local {
                    manifest,
                    intents,
                    ..
                }) => Some((manifest.clone(), intents.clone())),
                _ => None,
            };
            crate::runtime::state::RecoveryWal::DeferredLocal {
                writer_epoch: startup_lease.writer_epoch,
                prepared,
            }
        } else {
            crate::runtime::state::RecoveryWal::Replay {
                writer_epoch: startup_lease.writer_epoch,
            }
        };
        let state =
            initialize_startup_state(opts, storage_path, recovery, wal_fence.clone(), scope)?;
        let streaming_wal = wal_fence
            .map(|fence| super::streaming_recovery::StartupWalReplay::local(opts, &state, fence));
        Ok(Self {
            state,
            runtime_config,
            sst_inventory: None,
            cloud_storage_for_restore: None,
            cloud_metadata_storage_for_mirror: None,
            remote_block_cache: None,
            streaming_wal,
        })
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod authority_tests {
    use super::*;

    #[test]
    fn should_preserve_registry_when_startup_validity_expires_before_ddl_cas() {
        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
            "startup-ddl-expiry".into(),
        ));
        let lease = Arc::new(
            cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
                cntryl_midge_durability::lease::CloudLeaseConfig {
                    bucket: "startup-ddl-expiry".into(),
                    prefix: "test/".into(),
                },
                directory.path().join("lease"),
                Arc::clone(&cloud),
            ),
        );
        let validity = lease.lease_validity();
        let lease_object: Arc<dyn cntryl_midge_durability::lease::PrimaryLease> = lease;
        let startup =
            StartupLease::acquire_for_test(lease_object, Some(Arc::clone(&validity))).unwrap();
        let storage = cntryl_midge_storage::HybridStorage::with_policy(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        );
        let registry_key = crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY;
        assert!(storage
            .remote_object_proof_optional(registry_key)
            .unwrap()
            .is_none());
        fail::cfg_callback("midge::ddl::before_remote_cas", move || {
            validity.expire_for_test();
        })
        .unwrap();

        // Act
        let result = fence_provider_ddl(&storage, &startup, std::time::Duration::from_secs(5));

        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
        assert!(storage
            .remote_object_proof_optional(registry_key)
            .unwrap()
            .is_none());
    }
}

#[cfg(test)]
mod bootstrap_cache_tests {
    use super::*;
    use cntryl_midge_core::io::{Fs, FsPath};

    fn cache(files: &[&str], directories: &[&str]) -> StartupStoragePath {
        let root = Arc::new(cntryl_midge_core::io::MockFs::new());
        for directory in directories {
            root.create_dir_all(&FsPath::new(*directory)).unwrap();
        }
        for file in files {
            root.open(
                &FsPath::new(*file),
                cntryl_midge_core::io::OpenOptions {
                    mode: cntryl_midge_core::io::OpenMode::ReadWrite,
                    create: true,
                    create_new: true,
                    truncate: false,
                },
            )
            .and_then(|mut handle| handle.append(bytes::Bytes::from_static(b"state")))
            .unwrap();
        }
        StartupStoragePath {
            prepared: None,
            db_path: std::path::PathBuf::from("named-cache"),
            memory_mode: false,
            root,
            held_database: false,
        }
    }

    #[test]
    fn should_accept_bootstrap_when_cache_root_holds_only_empty_directories() {
        // Arrange
        let path = cache(&[], &["wal", "sst/nested"]);

        // Act
        let result = require_empty_local_cache_for_cloud_bootstrap(&path, None, None);

        // Assert
        assert!(result.is_ok(), "{result:?}");
    }

    #[test]
    fn should_refuse_bootstrap_when_cache_root_holds_nested_file() {
        // Arrange
        let path = cache(&["sst/nested/000001.sst"], &["wal"]);

        // Act
        let result = require_empty_local_cache_for_cloud_bootstrap(&path, None, None);

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::RecoveryFailed(message)) if message.contains("000001.sst")),
            "{result:?}"
        );
    }

    #[test]
    fn should_ignore_only_the_host_shared_store_when_checking_a_simulated_cache() {
        // Arrange
        let path = cache(&["cloud_store/metadata/lease"], &["wal"]);

        // Act
        let result =
            require_empty_local_cache_for_cloud_bootstrap(&path, Some("cloud_store"), None);

        // Assert
        assert!(result.is_ok(), "{result:?}");
        path.root
            .open(
                &FsPath::new("wal/copied.wal"),
                cntryl_midge_core::io::OpenOptions {
                    mode: cntryl_midge_core::io::OpenMode::ReadWrite,
                    create: true,
                    create_new: true,
                    truncate: false,
                },
            )
            .unwrap();
        assert!(
            require_empty_local_cache_for_cloud_bootstrap(&path, Some("cloud_store"), None,)
                .is_err()
        );
    }
}

#[cfg(all(test, feature = "internal-testing"))]
mod shared_simulated_authority_tests {
    use crate::{Clock, Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::sync::Arc;
    use std::time::Duration;

    struct FixedClock(u64);
    impl Clock for FixedClock {
        fn now_millis(&self) -> u64 {
            self.0
        }
    }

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
        let options = |path: &std::path::Path, millis| {
            OpenOptions::cloud_simulated(path, "shared", "takeover")
                .object_store_for_testing(Arc::clone(&backend))
                .lease_clock_for_testing(Arc::new(FixedClock(millis)))
                .lease_clock_skew_tolerance(Duration::ZERO)
                .build()
        };
        let mut predecessor = Engine::open(options(first_cache.path(), 1_800_000_000_000)?)?;
        let family = predecessor.create_column_family("preserved")?;
        let mut seed = predecessor.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        seed.put(b"seed".to_vec(), b"shared".to_vec(), None)?;
        seed.commit(WriteOptions::cloud_strict())?;
        predecessor.flush_cf(&family)?;
        let mut stale = predecessor.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        stale.put(b"stale".to_vec(), b"invalid".to_vec(), None)?;
        let old_epoch = predecessor.lease_state.lease.as_ref().unwrap().epoch();
        predecessor
            .lease_state
            .heartbeat
            .as_ref()
            .unwrap()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stop();

        // Act
        let mut successor = Engine::open(options(second_cache.path(), 1_800_000_060_000)?)?;
        let recovered = successor
            .get_column_family("preserved")
            .expect("shared DDL survives cold cache");
        let read = successor.begin_tx(recovered.id(), TransactionMode::ReadOnly)?;
        let value = read.get(b"seed")?;
        drop(read);
        let stale_result = stale.commit(WriteOptions::cloud_strict());

        // Assert
        assert!(successor.lease_state.lease.as_ref().unwrap().epoch() > old_epoch);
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
