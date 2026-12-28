//! Main KV store engine
//!
//! Public API for database operations.
//!
//! The engine provides a transaction-scoped API for all data operations.
//! All reads and writes execute within explicit transactions.
//!
//! Key responsibilities:
//! - Transaction lifecycle entry (`begin_tx`)
//! - Column family management
//! - Flush and compaction control
//! - Metrics and observability
//!
//! Point operations (get, put, delete, scan) are methods on Transaction.
//! Transaction finalization and range tombstones are also transaction-scoped.

#[cfg(test)]
use crate::runtime::RuntimeState;
use crate::runtime::{next_request_id, Runtime, RuntimeHandle, RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
#[cfg(test)]
use cntryl_midge_durability::lease::PrimaryLease;
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

static IN_MEMORY_OPEN_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) mod api;
mod backup;
mod handoff;
pub use handoff::{
    PreparationStatus, PreparedReplacement, WriterHandoffConfig, WriterState, WriterStateChange,
};
mod ingest;
#[cfg(test)]
pub(crate) use ingest::IngestCoordinator;
mod lease_state;
mod metrics;
mod ordered_scratch;
mod startup;
#[cfg(feature = "failpoints")]
pub use startup::{install_manual_caller_expiry, OwnerExit};
mod verification;

pub use api::{
    BlockCachePolicy, CloudWritePolicy, ConflictPolicy, Direction, DurabilityPolicy, Goal,
    IteratorState, Key, MemoryBudget, OpenOptions, OpenOptionsBuilder, Query, RecoveryPolicy,
    ScanIterator, SharedMemoryBudget, Storage, Transaction, TransactionMode, Value,
    WorkloadProfile, WriteOptions,
};
pub use backup::{BackupManifest, BackupObject, BackupStorageKind};
pub use cntryl_midge_core::types::ColumnFamilyId;
use lease_state::LeaseState;
pub use metrics::EngineMetrics;
pub use ordered_scratch::{
    OrderedScratchCancellation, OrderedScratchLimits, OrderedScratchReader, OrderedScratchRecord,
    OrderedScratchWriter,
};
pub use verification::StorageVerifier;

/// Column family handle for API operations
#[derive(Debug, Clone)]
pub struct ColumnFamilyHandle {
    id: ColumnFamilyId,
    name: String,
}

impl ColumnFamilyHandle {
    #[must_use]
    pub fn new(id: ColumnFamilyId, name: String) -> Self {
        Self { id, name }
    }

    #[must_use]
    pub fn id(&self) -> ColumnFamilyId {
        self.id
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// The main Midge KV store
///
/// This is a thin façade over the runtime. All state and background work
/// is managed by the runtime actors.
pub struct Engine {
    handoff: Option<handoff::Incumbent>,
    #[cfg(feature = "internal-testing")]
    metadata_accounting: cntryl_midge_durability::metadata::accounting::MetricsHandle,
    /// Runtime (owns the event loop thread)
    runtime: Option<Runtime>,
    /// Handle to submit work to the runtime
    runtime_handle: RuntimeHandle,
    cloud_wal_recovery_memory: Option<cntryl_midge_core::types::CloudWalRecoveryMemorySnapshot>,
    /// Database path
    db_path: PathBuf,
    /// The database root; transaction spill runs are written below it.
    root: Arc<dyn cntryl_midge_core::io::Fs>,
    /// Pure in-memory mode flag.
    memory_mode: bool,
    /// True when opened in cloud-backed mode.
    cloud_mode: bool,
    /// True when cloud mode uses the in-process filesystem simulator.
    simulated_cloud_mode: bool,
    /// Host directory holding every durable file, which a backup captures.
    /// `None` when the root, or a simulated cloud's store, is not a host
    /// directory.
    backup_source: Option<PathBuf>,
    /// Latest committed sequence observed by the engine.
    ///
    /// Sequence numbers are allocated inside the runtime (at WAL append time) and
    /// returned via `RuntimeResponse::WalAppended { sequence, .. }`.
    sequence: Arc<std::sync::atomic::AtomicU64>,
    /// Next snapshot ID counter (local only, not related to sequence numbers)
    next_snapshot_id: std::sync::atomic::AtomicU64,
    lease_state: LeaseState,
    /// Per-CF ingest coordinators for write batching
    ingest_coordinators: dashmap::DashMap<ColumnFamilyId, Arc<ingest::IngestCoordinator>>,
    /// Shared bounded pool for resident transaction intents.
    transaction_memory_pool: Arc<crate::runtime::transaction_spill::TransactionMemoryPool>,
    ttl_clock: Arc<cntryl_midge_core::common::time::ObservedClock>,
    drop_transaction_wait_timeout: Duration,
}

impl Drop for Engine {
    fn drop(&mut self) {
        drop(self.handoff.take());
        let ingest_count = self.ingest_coordinators.len();
        self.ingest_coordinators.clear();
        tracing::trace!(count = ingest_count, "Engine: ingest coordinators dropped");

        // Runtime teardown can legitimately wait for a transaction owned by
        // the dropping thread or for a blocked storage worker. Hand that wait
        // to a detached reaper and move all fencing resources with it. The
        // Client retention is bounded; the lease remains renewed and owned
        // until every admitted runtime worker exits.
        self.lease_state
            .detach_reaper(self.runtime.take(), self.drop_transaction_wait_timeout);
    }
}

#[cfg(test)]
type CloudSstRecoveryProof = crate::runtime::cloud_startup::CloudSstRecoveryProof;

impl Engine {
    #[cfg(feature = "internal-testing")]
    pub(crate) fn checkpoint_metrics(
        &self,
    ) -> cntryl_midge_durability::metadata::accounting::MetricsHandle {
        self.metadata_accounting.clone()
    }

    #[cfg(test)]
    fn blocking_cloud_get(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        key: &str,
    ) -> MidgeResult<Vec<u8>> {
        crate::runtime::cloud_startup::cloud_io::BlockingCloudIo::new(cloud).get(key)
    }

    #[cfg(test)]
    fn blocking_cloud_put(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        key: &str,
        data: Vec<u8>,
    ) -> MidgeResult<()> {
        crate::runtime::cloud_startup::cloud_io::BlockingCloudIo::new(cloud).put(key, data)
    }

    #[cfg(test)]
    fn hydrate_cloud_metadata(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        lease: &cntryl_midge_durability::lease::CloudStorageLease,
        db_path: &Path,
        recovery_policy: RecoveryPolicy,
    ) -> MidgeResult<()> {
        crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata(
            cloud,
            lease
                .get_leader_store()
                .expect("provider-backed test lease has a leader store")
                .as_ref(),
            &cntryl_midge_core::io::real::test_root(db_path),
            db_path,
            recovery_policy,
        )
    }

    #[cfg(test)]
    fn mirror_cloud_metadata(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        lease: &cntryl_midge_durability::lease::CloudStorageLease,
        db_path: &Path,
        recovery_policy: RecoveryPolicy,
    ) -> MidgeResult<()> {
        let store = lease
            .get_leader_store()
            .expect("provider-backed test lease has a leader store");
        crate::runtime::cloud_startup::CloudStartupRecovery::mirror_cloud_metadata(
            cloud,
            &cntryl_midge_core::io::real::test_root(db_path),
            recovery_policy,
            crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                store: store.as_ref(),
                holder_id: &lease.holder_id(),
                writer_epoch: lease.epoch(),
            },
            &crate::runtime::MetadataPublicationLock::default(),
            |_| Ok(()),
        )
    }

    #[cfg(test)]
    fn validate_manifest_ssts_in_store(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
    ) -> MidgeResult<()> {
        crate::runtime::cloud_startup::CloudStartupRecovery::validate_manifest_ssts_in_store(
            state, cloud,
        )
    }

    #[cfg(test)]
    fn ensure_named_sst_cache_from_cloud_storage(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        sst_proofs: impl IntoIterator<Item = CloudSstRecoveryProof>,
    ) -> MidgeResult<()> {
        crate::runtime::cloud_startup::CloudStartupRecovery::ensure_named_sst_cache_from_cloud_storage(
            state, cloud, sst_proofs,
        )
    }

    #[cfg(test)]
    fn cloud_recovery_sst_proofs_for_intent_replay(
        state: &RuntimeState,
    ) -> Vec<CloudSstRecoveryProof> {
        crate::runtime::cloud_startup::CloudStartupRecovery::cloud_recovery_sst_proofs_for_intent_replay(state)
    }

    /// Open a database with explicit environment selection.
    ///
    /// The storage backend is specified by `OpenOptions.storage`. There is no
    /// inference from paths or sentinel strings.
    ///
    /// # Errors
    ///
    /// Returns an error when the engine cannot initialize its storage, runtime,
    /// manifest, or recovery state.
    #[tracing::instrument(level = "info", skip_all)]
    pub fn open(mut opts: OpenOptions) -> MidgeResult<Self> {
        #[cfg(feature = "internal-testing")]
        let prepared_attempt = opts.assigned_writer.as_ref().map(|_| opts.prepared.clone());
        let handoff_options = opts.handoff.clone().map(|config| {
            let mut serving = opts.clone();
            serving.prepared = None;
            serving.handoff_cache = None;
            serving.assigned_writer = None;
            serving.handoff_point = None;
            (handoff::Control::for_open(config, &mut opts), serving)
        });
        let mut engine = startup::EngineStartup::open_owned(opts)?;
        if let Some((control, opts)) = handoff_options {
            #[cfg(feature = "internal-testing")]
            let cold_fallback =
                prepared_attempt.is_some_and(|stage| stage.is_none_or(|stage| !stage.was_reused()));
            engine.handoff = Some(handoff::Incumbent::start(
                &engine,
                opts,
                control,
                #[cfg(feature = "internal-testing")]
                cold_fallback,
            )?);
        }
        Ok(engine)
    }

    /// Upgrade a closed FORMAT 9 database to FORMAT 10.
    ///
    /// The operation verifies the legacy metadata, retains the FORMAT 9
    /// source files, and switches the durable format marker after the new
    /// metadata is complete. Retrying a completed upgrade verifies the
    /// selected metadata. Cloud upgrades record a permanent compatibility
    /// gate that keeps older writers out before selecting the new metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be fenced for maintenance,
    /// its legacy metadata has an ambiguous boundary, or the new metadata
    /// and marker cannot be durably selected.
    pub fn upgrade_format_9(opts: &OpenOptions, timeout: Duration) -> MidgeResult<()> {
        startup::format_upgrade::upgrade(opts, timeout)
    }

    /// Get an existing column family by name.
    ///
    /// Returns None if the column family doesn't exist.
    pub fn get_column_family(&self, name: &str) -> Option<ColumnFamilyHandle> {
        if !self.runtime_handle.is_open() {
            return None;
        }
        self.runtime_handle
            .snapshot_cache
            .family_catalog()
            .iter()
            .find(|(_, family_name)| family_name.as_str() == name)
            .map(|(id, family_name)| ColumnFamilyHandle::new(*id, family_name.clone()))
    }

    /// Check if the primary instance lease is healthy.
    ///
    /// Returns `true` if this instance holds a valid, renewable lease.
    /// Returns `false` if lease renewal has failed, indicating this instance
    /// should stop accepting writes.
    ///
    /// ## Observability
    ///
    /// Applications should monitor this value and trigger alerts or graceful
    /// shutdown if it becomes false. Loss of lease means another instance may
    /// be attempting to take over, or there is a network/storage issue.
    ///
    /// ## Recommendation
    ///
    /// Poll this method periodically (e.g., every 10-30 seconds) and:
    /// - Log a warning if it returns false
    /// - Stop accepting new writes
    /// - Trigger graceful shutdown
    pub fn is_primary_lease_healthy(&self) -> bool {
        if self.writer_state() == WriterState::Retired {
            return false;
        }
        if let Some(ref heartbeat_mutex) = self.lease_state.heartbeat {
            if let Ok(heartbeat) = heartbeat_mutex.lock() {
                return heartbeat.is_healthy();
            }
        }
        // If we can't lock or lease is not present, assume unhealthy
        false
    }

    /// Force a flush of a specific column family
    ///
    /// # Errors
    ///
    /// Returns an error when the flush cannot be scheduled or completed.
    #[tracing::instrument(level = "debug", skip_all, fields(cf_id = cntryl_midge_core::telemetry::spans::number(cf.id())))]
    pub fn flush_cf(&self, cf: &ColumnFamilyHandle) -> MidgeResult<()> {
        let _guard = self
            .handoff
            .as_ref()
            .map(|_| self.runtime_handle.acquire_transaction_guard())
            .transpose()?;
        let response = self
            .runtime_handle
            .send_and_wait(RuntimeMsg::FlushMemtable {
                request_id: next_request_id()?,
                cf_id: cf.id(),
                caller_span: cntryl_midge_core::telemetry::CallerSpan::capture_for_family(cf.id()),
            })?;

        Self::finish_flush_response(response)
    }

    #[cfg(feature = "internal-testing")]
    pub(crate) fn flush_cf_with_timeout(
        &self,
        cf: &ColumnFamilyHandle,
        timeout: Duration,
    ) -> MidgeResult<()> {
        let request_id = next_request_id()?;
        let response = self.runtime_handle.send_and_wait_timeout(
            RuntimeMsg::FlushMemtable {
                request_id,
                cf_id: cf.id(),
                caller_span: cntryl_midge_core::telemetry::CallerSpan::capture_for_family(cf.id()),
            },
            timeout,
        )?;
        match response {
            Some(response) => Self::finish_flush_response(response),
            None => Err(MidgeError::Timeout(format!(
                "FlushMemtable request {request_id} exceeded caller wait {timeout:?}"
            ))),
        }
    }

    fn finish_flush_response(response: RuntimeResponse) -> MidgeResult<()> {
        match response {
            RuntimeResponse::Ok { .. } => Ok(()),
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to flush".to_string(),
            )),
        }
    }

    /// Begin a new transaction
    ///
    /// # Arguments
    /// * `cf_id` - Column family ID
    /// * `mode` - Transaction mode (`ReadOnly` or `ReadWrite`)
    ///
    /// # Errors
    ///
    /// Returns an error when snapshot registration fails or the column family does
    /// not exist. Cloud engines return [`MidgeError::Fenced`] when their lease is
    /// no longer valid; existing cloud transactions also reject reads.
    ///
    pub fn begin_tx(
        &self,
        cf_id: ColumnFamilyId,
        mode: api::TransactionMode,
    ) -> MidgeResult<api::Transaction> {
        let is_read_only = mode == api::TransactionMode::ReadOnly;
        if is_read_only {
            self.runtime_handle.diagnostics.record_read_only_begin_tx();
        }

        let runtime_transaction_guard = self.runtime_handle.acquire_transaction_guard()?;
        // Hold the registry's shared acquisition guard from snapshot capture
        // through pin publication. GC samples pins under the exclusive guard,
        // so an obsolete SST cannot be deleted in the capture/register window.
        // GC only try-locks it, because this thread may wait on the event loop
        // (a snapshot-cache miss) while holding the guard.
        // Any snapshot captured below starts at or after the committed
        // sequence read here, so it is a safe floor for the compaction horizon.
        let _snapshot_acquisition = self
            .runtime_handle
            .begin_snapshot_acquisition(self.sequence.load(std::sync::atomic::Ordering::SeqCst));
        #[cfg(test)]
        tests::snapshot_publication::pause_caller();

        if !self
            .runtime_handle
            .snapshot_cache
            .family_catalog()
            .contains_key(&cf_id)
        {
            return Err(MidgeError::InvalidArgument(format!(
                "column family {cf_id} does not exist"
            )));
        }

        let (start_sequence, read_snapshot) =
            self.acquire_transaction_snapshot(cf_id, is_read_only)?;

        // A shared shard lock finds the existing coordinator; only the first
        // transaction on a family takes the exclusive one to insert it.
        let coordinator = match self.ingest_coordinators.get(&cf_id) {
            Some(existing) => Arc::clone(existing.value()),
            None => Arc::clone(
                self.ingest_coordinators
                    .entry(cf_id)
                    .or_insert_with(|| Arc::new(ingest::IngestCoordinator::new(cf_id)))
                    .value(),
            ),
        };

        let read_snapshot = Arc::new(
            (*read_snapshot)
                .clone()
                .with_read_time_millis(self.ttl_clock.now_millis()),
        );

        let pinned_sst_names = read_snapshot.pinned_sst_names();

        let txn_id = self
            .next_snapshot_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        if !self.runtime_handle.register_snapshot_pin_while_acquiring(
            txn_id,
            start_sequence,
            pinned_sst_names,
        ) {
            return Err(MidgeError::Internal(format!(
                "snapshot {txn_id} is already registered"
            )));
        }
        self.runtime_handle.diagnostics.record_snapshot_register();

        Ok(api::Transaction::new(api::TransactionInit {
            runtime_handle: self.runtime_handle.clone(),
            coordinator,
            sequence_publisher: Arc::clone(&self.sequence),
            id: txn_id,
            cf_id,
            mode,
            start_sequence,
            read_snapshot: Some(read_snapshot),
            cloud_mode: self.cloud_mode,
            root: Arc::clone(&self.root),
            memory_mode: self.memory_mode,
            transaction_memory_pool: Arc::clone(&self.transaction_memory_pool),
            runtime_transaction_guard,
        }))
    }

    fn acquire_transaction_snapshot(
        &self,
        cf_id: ColumnFamilyId,
        is_read_only: bool,
    ) -> MidgeResult<(u64, Arc<crate::runtime::ReadSnapshot>)> {
        let committed_sequence = self.sequence.load(std::sync::atomic::Ordering::SeqCst);
        if let Some((cached_sequence, snapshot)) = self
            .runtime_handle
            .snapshot_cache
            .load_family(cf_id)
            .filter(|(sequence, _)| *sequence >= committed_sequence)
        {
            if is_read_only {
                self.runtime_handle
                    .diagnostics
                    .record_read_only_snapshot_cache_hit();
            }
            return Ok((cached_sequence, snapshot));
        }

        if is_read_only {
            self.runtime_handle
                .diagnostics
                .record_read_only_snapshot_cache_miss();
        }
        match self
            .runtime_handle
            .send_and_wait(RuntimeMsg::BeginTransaction {
                request_id: next_request_id()?,
                cf_id,
            })? {
            RuntimeResponse::BeginTransactionResult {
                start_sequence,
                snapshot: Some(snapshot),
                ..
            } => Ok((start_sequence, snapshot)),
            RuntimeResponse::BeginTransactionResult { snapshot: None, .. } => Err(
                MidgeError::InvalidArgument(format!("column family {cf_id} does not exist")),
            ),
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to BeginTransaction".to_string(),
            )),
        }
    }

    /// Capture read-path diagnostics owned by this engine's runtime.
    ///
    /// This doc-hidden benchmark hook deliberately scopes the snapshot to one
    /// engine, so another engine in the same process cannot contaminate a
    /// before/after measurement window.
    #[cfg(feature = "internal-testing")]
    #[must_use]
    #[doc(hidden)]
    pub fn read_path_diagnostics_snapshot_for_benchmarks(
        &self,
    ) -> crate::diagnostics::ReadPathDiagnosticsSnapshot {
        self.runtime_handle.read_path_diagnostics_snapshot()
    }

    /// Count production grandparent-overlap output rolls for one engine.
    #[cfg(feature = "internal-testing")]
    #[must_use]
    #[doc(hidden)]
    pub fn compaction_grandparent_overlap_roll_count_for_benchmarks(&self) -> u64 {
        self.runtime_handle
            .diagnostics
            .grandparent_overlap_roll_count()
    }

    #[cfg(feature = "internal-testing")]
    pub(crate) fn write_admission_snapshot(&self) -> crate::diagnostics::WriteAdmissionSnapshot {
        self.runtime_handle.diagnostics.write_admission_snapshot()
    }

    /// Highest sequence the cloud authority has acknowledged as durable.
    ///
    /// Every commit at or below this sequence that has a WAL record survives
    /// loss of the local cache and is recoverable by a successor that opens
    /// from the cloud. Commits above it are visible and may be locally durable,
    /// but are promised to nothing beyond the surviving local cache. The
    /// frontier only advances.
    ///
    /// A commit with [`WriteOptions::best_effort()`](crate::WriteOptions::best_effort)
    /// has no WAL record. The frontier can pass its sequence while the commit is
    /// only in memory; a published flush of its column family makes it cloud
    /// durable. Ask [`Engine::wait_cloud_durable`] about such a commit.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` on storage that is not
    /// cloud-backed, where there is no cloud frontier to report, and
    /// propagates a runtime metrics failure.
    pub fn cloud_durable_sequence(&self) -> MidgeResult<u64> {
        if !self.cloud_mode {
            return Err(MidgeError::InvalidArgument(
                "cloud durability is tracked only on cloud-backed storage".to_string(),
            ));
        }
        Ok(self.metrics().get_runtime_metrics()?.wal_cloud_durable_seq)
    }

    /// Wait until the cloud holds the commit at `sequence`, and every commit
    /// before it that has a WAL record.
    ///
    /// Pair this with [`Transaction::commit_with_sequence`](api::Transaction::commit_with_sequence):
    /// commit at local latency with `WriteOptions::cloud_async()`, then wait
    /// here only where the stronger guarantee is needed. Waiting may seal the
    /// open WAL segment early so the covering upload starts, as
    /// `cloud_strict()` does.
    ///
    /// Returns `Ok(true)` once the cloud holds the commit, and `Ok(false)`
    /// when it does not yet: the caller's deadline passed, the runtime
    /// exhausted its own confirmation budget, it reported backpressure or a
    /// transient failure, or no commit has reached `sequence`. None of those is
    /// final; the runtime keeps retrying the covering upload where one exists,
    /// and a later wait may succeed.
    ///
    /// A commit with [`WriteOptions::best_effort()`](crate::WriteOptions::best_effort)
    /// skipped the WAL, so no upload covers it. A wait for its sequence ends
    /// with `Ok(true)` only after a flush that covers it is published. The wait
    /// does not start that flush; call [`Engine::flush_cf`]. A wait for a later
    /// sequence says nothing about it. The engine that made the commit has to
    /// answer: after a reopen, whether the commit survived shows in the data.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` on storage that is not
    /// cloud-backed, `MidgeError::Fenced` when this writer no longer holds
    /// authority and can no longer prove cloud durability, and other
    /// non-retryable runtime failures as reported.
    pub fn wait_cloud_durable(&self, sequence: u64, timeout: Duration) -> MidgeResult<bool> {
        if !self.cloud_mode {
            return Err(MidgeError::InvalidArgument(
                "cloud durability is tracked only on cloud-backed storage".to_string(),
            ));
        }
        let request_id = next_request_id()?;
        let _guard = self
            .handoff
            .as_ref()
            .map(|_| self.runtime_handle.acquire_transaction_guard())
            .transpose()?;
        let msg = RuntimeMsg::WaitCloudDurable {
            request_id,
            sequence,
            asserted_family: None,
        };
        match self.runtime_handle.send_and_wait_timeout(msg, timeout)? {
            Some(RuntimeResponse::Ok { .. }) => Ok(true),
            // The caller's deadline passed, or the runtime reported a retryable
            // condition (its own confirmation budget, upload backpressure, a
            // transient provider failure): all mean "not covered yet".
            None => Ok(false),
            Some(RuntimeResponse::Error { error, .. })
                if matches!(
                    error.severity(),
                    cntryl_midge_core::common::Severity::Backpressure
                        | cntryl_midge_core::common::Severity::Transient
                ) =>
            {
                Ok(false)
            }
            Some(RuntimeResponse::Error { error, .. }) => Err(error),
            Some(other) => Err(MidgeError::Internal(format!(
                "Unexpected response to WaitCloudDurable: {other:?}"
            ))),
        }
    }

    /// Wait for a write stall to clear for `cf_id`.
    ///
    /// Returns `Ok(true)` if the stall cleared within `timeout`, `Ok(false)` on timeout.
    ///
    /// # Errors
    ///
    /// Returns an error when the wait request cannot be sent or the runtime reports a failure.
    pub fn wait_for_write_stall_clear(
        &self,
        cf_id: ColumnFamilyId,
        timeout: Duration,
    ) -> MidgeResult<bool> {
        let request_id = next_request_id()?;

        let msg = RuntimeMsg::WaitForWriteStallClear { request_id, cf_id };
        let resp = self.runtime_handle.send_and_wait_timeout(msg, timeout)?;

        match resp {
            Some(RuntimeResponse::Ok { .. }) => Ok(true),
            Some(RuntimeResponse::Error { error, .. }) => Err(error),
            Some(other) => Err(MidgeError::Internal(format!(
                "Unexpected response to WaitForWriteStallClear: {other:?}"
            ))),
            None => {
                // Best-effort cancel: prevents waiter accumulation under timeouts.
                let _ = self
                    .runtime_handle
                    .send(RuntimeMsg::CancelWaitForWriteStallClear {
                        wait_request_id: request_id,
                    });
                Ok(false)
            }
        }
    }

    /// Shutdown the engine gracefully within `timeout`.
    ///
    /// Once shutdown begins, the engine remains in the closing state and
    /// rejects new work with `Busy`. After it has stopped, every other call on
    /// the engine or its handles returns [`MidgeError::Closed`]. From this
    /// method, `Busy` and caller-deadline `Timeout` leave cleanup
    /// retryable; callers may release active transactions or wait for blocked
    /// storage I/O and invoke this method again. A cloud-upload drain `Timeout`
    /// is the runtime's terminal durability result and is replayed on later
    /// calls. So is the `Internal` error after a panic of the event loop: its
    /// final flush did not run. The caller timeout does not cancel in-flight
    /// durability I/O.
    /// Writer fencing remains held until every runtime worker has exited.
    /// Dropping the Engine instead uses the configured transaction wait window
    /// (30 seconds by default), then fences outliving transactions and drains
    /// admitted effects before releasing writer authority. A blocked physical
    /// effect can therefore retain the lease beyond that transaction window.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::Busy` while transactions remain active,
    /// `MidgeError::Timeout` when the deadline elapses, or a durability error
    /// reported by the runtime during its final flush. Returns
    /// `MidgeError::ResourceLimit` if the fencing cleanup worker cannot start.
    pub fn shutdown(&mut self, timeout: Duration) -> MidgeResult<()> {
        let started = std::time::Instant::now();
        if let Some(worker) = &mut self.handoff {
            self.runtime_handle.lifecycle.begin_shutdown();
            worker.stop_within(timeout.saturating_sub(started.elapsed()))?;
        }
        let timeout = timeout.saturating_sub(started.elapsed());
        let started = std::time::Instant::now();
        if self.lease_state.pending_cleanup.is_some() {
            return self.lease_state.wait_for_cleanup(timeout);
        }

        let Some(runtime) = self.runtime.as_mut() else {
            if !self.lease_state.has_resources() {
                return self
                    .runtime_handle
                    .shutdown(timeout.saturating_sub(started.elapsed()));
            }
            // The runtime ended in an earlier call that could not release the
            // lease. Its result still counts.
            let terminal_result = self
                .runtime_handle
                .shutdown(timeout.saturating_sub(started.elapsed()));
            self.lease_state.schedule_cleanup(terminal_result)?;
            return self
                .lease_state
                .wait_for_cleanup(timeout.saturating_sub(started.elapsed()));
        };
        let shutdown_result = self.runtime_handle.shutdown(timeout);
        if matches!(&shutdown_result, Err(MidgeError::Busy(_))) {
            return shutdown_result;
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if !runtime.wait_for_exit(remaining) {
            if matches!(&shutdown_result, Err(MidgeError::Timeout(_))) {
                let runtime = self.runtime.take().ok_or_else(|| {
                    MidgeError::Internal("runtime cleanup requested without a runtime".to_string())
                })?;
                self.ingest_coordinators.clear();
                if let Err((error, runtime)) = self
                    .lease_state
                    .schedule_runtime_cleanup(runtime, self.runtime_handle.clone())
                {
                    self.runtime = Some(*runtime);
                    return Err(error);
                }
                return shutdown_result;
            }
            return Err(MidgeError::Timeout(
                "runtime workers did not terminate before shutdown deadline".to_string(),
            ));
        }

        self.runtime.take();
        self.ingest_coordinators.clear();
        if !self.lease_state.has_resources() {
            return shutdown_result;
        }
        self.lease_state.schedule_cleanup(shutdown_result)?;
        self.lease_state
            .wait_for_cleanup(timeout.saturating_sub(started.elapsed()))
    }

    // === Column Family Lifecycle ===

    /// Checkpoint the manifest after a column-family change has committed.
    ///
    /// The change is already durable in the manifest journal and applied to
    /// the local registry, so a checkpoint failure must not report the DDL as
    /// rejected: a caller would retry a create that exists or a drop that
    /// already happened. The runtime records a failed checkpoint as a
    /// persistence anomaly; a request that never reached it is only logged.
    fn checkpoint_after_committed_ddl(&self, operation: &'static str) {
        if self.cloud_mode {
            return;
        }
        let outcome = next_request_id().and_then(|request_id| {
            self.runtime_handle
                .send_and_wait(RuntimeMsg::ManifestPersist {
                    request_id,
                    origin: cntryl_midge_durability::metadata::accounting::Origin::Ddl,
                })
        });
        match outcome {
            Ok(RuntimeResponse::Error { error, .. }) | Err(error) => {
                tracing::warn!(operation, %error, "manifest checkpoint after committed DDL failed");
            }
            Ok(_) => {}
        }
    }

    /// Create a new column family with the given name
    ///
    /// # Errors
    ///
    /// Names must be non-empty UTF-8 strings of at most 255 bytes, must not
    /// contain NUL, and must not be the reserved name `default`.
    ///
    /// Returns [`MidgeError::InvalidArgument`] when a name violates those
    /// restrictions. Returns
    /// [`MidgeError::ResourceLimit`] when the column-family ID space is
    /// exhausted. [`MidgeError::OutcomeUnknown`] means the submitted create
    /// may have committed after the caller stopped waiting, the runtime
    /// exited, or a local journal write failed. Reconcile the family catalog
    /// before retrying; an uncertain local journal write or runtime exit
    /// requires reopening the engine.
    pub fn create_column_family(&self, name: &str) -> MidgeResult<ColumnFamilyHandle> {
        let _guard = self
            .handoff
            .as_ref()
            .map(|_| self.runtime_handle.acquire_transaction_guard())
            .transpose()?;
        let response =
            self.runtime_handle
                .send_ddl_and_wait(RuntimeMsg::ManifestCreateColumnFamily {
                    request_id: next_request_id()?,
                    name: name.to_string(),
                })?;

        match response {
            RuntimeResponse::ColumnFamilyCreated { cf_id, .. } => {
                let handle = ColumnFamilyHandle::new(cf_id, name.to_string());
                self.checkpoint_after_committed_ddl("create_column_family");

                Ok(handle)
            }
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to create_column_family".to_string(),
            )),
        }
    }

    /// Drop a column family by ID after all committed memtable data has been
    /// flushed.
    ///
    /// # Errors
    ///
    /// Returns [`MidgeError::InvalidArgument`] for the default, missing, or
    /// already-dropped column family.
    ///
    /// Returns [`MidgeError::UnflushedDataPresent`] -- and only that error --
    /// when committed data remains in the active memtable. That is the sole
    /// signal that licenses [`Self::drop_column_family_discarding_unflushed`];
    /// ask [`MidgeError::licenses_unflushed_discard`] rather than matching on
    /// a variant.
    ///
    /// A definite rejection, [`MidgeError::Busy`] included, means the drop did
    /// not happen. `Busy` here reports in-flight flush publication, a remote
    /// DDL registry CAS conflict, an active storage-verification barrier, or
    /// shutdown -- conditions that clear on their own and say nothing about
    /// unflushed data. Retry the safe drop; never escalate to the destructive
    /// variant on anything but the licence above. [`MidgeError::OutcomeUnknown`]
    /// means an admitted drop may have committed after its response deadline,
    /// a runtime exit, or a local journal write failure. Reconcile the family
    /// catalog before retrying; an uncertain local journal write or runtime
    /// exit requires reopening. A cloud DDL authority failure can also require
    /// reconciliation before retrying.
    pub fn drop_column_family(&self, cf_id: ColumnFamilyId) -> MidgeResult<()> {
        self.drop_column_family_inner(cf_id, false)
    }

    /// Destructively drop a column family even when committed data remains in
    /// its active memtable.
    ///
    /// Flush and compaction publication already in flight are still quiesced
    /// before the drop. This method makes the otherwise rejected data loss
    /// explicit at the call site.
    ///
    /// # Errors
    ///
    /// Returns [`MidgeError::InvalidArgument`] for the default, missing, or
    /// already-dropped column family. Other errors report persistence or
    /// runtime failures.
    pub fn drop_column_family_discarding_unflushed(
        &self,
        cf_id: ColumnFamilyId,
    ) -> MidgeResult<()> {
        self.drop_column_family_inner(cf_id, true)
    }

    fn drop_column_family_inner(
        &self,
        cf_id: ColumnFamilyId,
        discard_unflushed: bool,
    ) -> MidgeResult<()> {
        let _guard = self
            .handoff
            .as_ref()
            .map(|_| self.runtime_handle.acquire_transaction_guard())
            .transpose()?;
        let response =
            self.runtime_handle
                .send_ddl_and_wait(RuntimeMsg::ManifestDropColumnFamily {
                    request_id: next_request_id()?,
                    cf_id,
                    discard_unflushed,
                });

        if matches!(
            response,
            Ok(RuntimeResponse::Ok { .. }) | Err(MidgeError::OutcomeUnknown(_))
        ) {
            self.ingest_coordinators.remove(&cf_id);
        }

        match response? {
            RuntimeResponse::Ok { .. } => {
                if let Some(tracking) = self.runtime_handle.lifecycle.handoff.get() {
                    tracking
                        .unlogged_families
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&cf_id);
                }
                self.checkpoint_after_committed_ddl("drop_column_family");

                Ok(())
            }
            RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(MidgeError::Internal(
                "Unexpected response to drop_column_family".to_string(),
            )),
        }
    }

    /// List all active column families
    ///
    /// # Errors
    ///
    /// This method currently does not return an error, but preserves a result-based
    /// API for compatibility with future runtime-backed implementations.
    pub fn list_column_families(&self) -> MidgeResult<Vec<ColumnFamilyHandle>> {
        self.runtime_handle.ensure_open()?;
        Ok(self
            .runtime_handle
            .snapshot_cache
            .family_catalog()
            .iter()
            .map(|(id, name)| ColumnFamilyHandle::new(*id, name.clone()))
            .collect())
    }

    /// Compact all data (schedule compactions and wait for completion)
    ///
    /// # Errors
    ///
    /// Returns an error when compaction scheduling or completion fails.
    #[tracing::instrument(level = "debug", skip_all)]
    pub fn compact_all(&self) -> MidgeResult<()> {
        let _guard = self
            .handoff
            .as_ref()
            .map(|_| self.runtime_handle.acquire_transaction_guard())
            .transpose()?;
        let request_id = next_request_id()?;
        let resp = self
            .runtime_handle
            .send_and_wait(crate::runtime::RuntimeMsg::CompactAll { request_id })?;

        match resp {
            crate::runtime::RuntimeResponse::Ok { .. } => Ok(()),
            crate::runtime::RuntimeResponse::Error { error, .. } => Err(error),
            _ => Err(cntryl_midge_core::common::MidgeError::Internal(
                "unexpected response to CompactAll".to_string(),
            )),
        }
    }

    /// Return the dedicated runtime observability façade.
    #[must_use]
    pub fn metrics(&self) -> EngineMetrics {
        EngineMetrics::new(self.runtime_handle.clone(), self.cloud_wal_recovery_memory)
    }

    /// Return the dedicated online storage-integrity façade.
    #[must_use]
    pub fn storage_verifier(&self) -> StorageVerifier {
        StorageVerifier::new(
            self.runtime_handle.clone(),
            Arc::clone(&self.root),
            self.db_path.clone(),
            self.memory_mode,
            self.cloud_mode,
        )
    }

    // === Internal helpers ===
}

#[cfg(test)]
mod tests;
