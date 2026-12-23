//! Event loop — central message dispatcher
//!
//! Receives messages from `RuntimeHandle` and routes them to the correct actor.
//!
//! Maintainer note:
//! - Per-request routing flows through `respond()`.
//! - `EventLoop` never touches `pending_responses` directly.
//! - All read paths are local (memtables → SST later).
//! - All actor responses flow through `respond()`.
//!
//! # Module structure
//!
//! The event loop is split across domain-specific files:
//!
//! - `read_path` — point reads, range scans, durability-aware message handlers
//! - `durability_sync` — WAL sync, group commit, durability waiter completion
//! - `cloud_integration` — `CloudAsync` WAL flush, cloud ack/fail handling
//! - `write_batch` — group commit write draining, backpressure / write stall

mod cloud_coordinator;
mod cloud_integration;
mod cloud_maintenance;
mod cloud_memtable_admission;
mod compaction;
mod compaction_retry;
mod control;
mod coordination;
mod ddl_recovery;
mod dispatch;
mod durability_sync;
mod fencing;
mod flush;
mod flush_pipeline;
mod gc;
mod groups;
mod manifest;
mod memtable_apply;
mod metadata_mirror;
mod read_path;
mod resources;
mod scheduler;
mod shutdown;
mod snapshot;
mod sst_names;
mod validation;
mod verification;
mod wal;
mod wal_pipeline;
mod wal_retention;
mod wal_transition;
mod write_batch;

use crossbeam::channel::Sender;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

/// How flush work is executed for one `EventLoop`.
///
/// This is an explicit construction-time choice rather than a `cfg!(test)`
/// branch, so the scheduling semantics a test exercises are the ones it asked
/// for and are reproducible in a production build.
pub(crate) enum FlushWorkerMode {
    /// Flush jobs run on the flush actor's worker threads; completions are
    /// observed asynchronously by the event loop, and background coordinators
    /// post follow-up work back through the supplied runtime channel.
    Background(Sender<RuntimeMsg>),
    /// Flush jobs are drained to completion inline, before the call that
    /// scheduled them returns. There is no runtime channel for background
    /// workers to post back through.
    ///
    /// Only test fixtures construct the loop this way today. The variant stays
    /// in the production enum so flush scheduling is chosen the same way, from
    /// the same table, in every build.
    #[cfg_attr(not(test), allow(dead_code))]
    Inline,
}

impl FlushWorkerMode {
    fn worker_msg_tx(self) -> Option<Sender<RuntimeMsg>> {
        match self {
            FlushWorkerMode::Background(tx) => Some(tx),
            FlushWorkerMode::Inline => None,
        }
    }

    const fn is_inline(&self) -> bool {
        matches!(self, FlushWorkerMode::Inline)
    }
}

/// SST names reserved per durable reservation (#491).
const BACKGROUND_COMPACTION_CHECK_INTERVAL: Duration = Duration::from_secs(30);
const STARTUP_CLOUD_MAINTENANCE_DELAY: Duration = Duration::from_millis(100);
const HYBRID_STORAGE_POLL_INTERVAL: Duration = Duration::from_millis(5);

use super::actors::{CompactionActor, FlushActor, GcActor, ManifestActor, WalActor};
use super::durability::DurabilityCoordinator;
use super::read_resources::ReadResources;
use super::read_snapshot::ReadSnapshot;
use super::snapshot_cache::SnapshotCache;
use super::state::RuntimeState;
use super::{MetadataPublicationLock, ResponseRouter, RuntimeMsg, RuntimeResponse};
use crate::runtime::actors::compaction::publication::{
    CompactionPublishActor, CompactionPublishCompletion,
};
use crate::runtime::actors::flush::FlushWorkerResult;

struct RecoveredCloudWalConfig {
    remote_segments: BTreeMap<u64, crate::runtime::RecoveredCloudWalSegment>,
    local_segments: BTreeMap<u64, crate::runtime::RecoveredCloudWalSegment>,
    /// Recovery sealed the tail at open: start the uploads it owes then,
    /// as far as the upload queue admits (#843).
    upload_at_open: bool,
}

impl RecoveredCloudWalConfig {
    /// The obligations `config` recovered, and in `CloudAsync` the tail
    /// recovery sealed at open: owed to the cloud like any sealed local
    /// segment, and uploaded from the open on.
    fn with_sealed_tail(
        config: &super::RuntimeConfig,
        sealed_tail: Option<crate::runtime::wal_history::SealedSegment>,
    ) -> Self {
        let mut recovered = Self::from(config);
        if config.wal_durability_policy
            != cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync
        {
            return recovered;
        }
        if let Some(sealed) = sealed_tail {
            recovered.upload_at_open = true;
            recovered.local_segments.insert(
                sealed.id,
                crate::runtime::RecoveredCloudWalSegment {
                    max_sequence: sealed.facts.link.last_seq,
                    writer_epoch: sealed.epoch,
                },
            );
        }
        recovered
    }
}

impl From<&super::RuntimeConfig> for RecoveredCloudWalConfig {
    fn from(config: &super::RuntimeConfig) -> Self {
        let with_epochs = |segments: &BTreeMap<u64, u64>, epochs: &BTreeMap<u64, u64>| {
            segments
                .iter()
                .map(|(segment_id, max_sequence)| {
                    (
                        *segment_id,
                        crate::runtime::RecoveredCloudWalSegment {
                            max_sequence: *max_sequence,
                            writer_epoch: epochs.get(segment_id).copied().unwrap_or_default(),
                        },
                    )
                })
                .collect()
        };
        Self {
            remote_segments: with_epochs(
                &config.recovered_cloud_wal_segments,
                &config.recovered_cloud_wal_segment_epochs,
            ),
            local_segments: with_epochs(
                &config.recovered_local_wal_segments,
                &config.recovered_local_wal_segment_epochs,
            ),
            upload_at_open: false,
        }
    }
}

use cloud_coordinator::CloudCoordinator;
use coordination::{ManifestPublicationGate, VerificationBarrier, WriteStallWaiters};

struct EventLoopActors {
    flush_actor: FlushActor,
    compaction_actor: CompactionActor,
    compaction_publish_actor: CompactionPublishActor,
    wal_actor: WalActor,
    gc_actor: GcActor,
    manifest_actor: ManifestActor,
    cloud_coordinator: CloudCoordinator,
}

struct RequestRouting {
    router: Arc<ResponseRouter>,
    inline_responses: RefCell<HashMap<u64, Sender<RuntimeResponse>>>,
    pending_msg: Option<RuntimeMsg>,
    runtime_response_timeout: Duration,
}

struct PublicationCoordination {
    metadata_publication_lock: MetadataPublicationLock,
    verification_barrier: VerificationBarrier,
    publication_gate: ManifestPublicationGate,
    compaction_publish_result_rx: crossbeam::channel::Receiver<CompactionPublishCompletion>,
    deferred_compaction_result: Option<CompactionPublishCompletion>,
    compaction_publication: compaction::PublicationSlot<compaction::PendingCompactionPublication>,
    flush_barrier_waiters:
        HashMap<cntryl_midge_core::types::ColumnFamilyId, Vec<flush::FlushBarrierWaiter>>,
}

struct PipelineCoordination {
    wal_commits: wal_pipeline::WalCommitPipeline,
    memtable_apply: memtable_apply::MemtableApplyCoordinator,
    validation: validation::ValidationCoordinator,
    durability: DurabilityCoordinator,
    wal_transition: crate::runtime::wal_transition::WalTransitionProtocol,
    pending_cloud_seal: Option<cloud_integration::sealing::PendingCloudSeal>,
    flush_worker_result_rx: crossbeam::channel::Receiver<FlushWorkerResult>,
    deferred_flush_results: std::collections::VecDeque<FlushWorkerResult>,
    pending_flush_mirrors: std::collections::VecDeque<flush_pipeline::PendingFlushMirror>,
    inline_flush_worker: bool,
    background_compaction_schedule: crate::runtime::retry_schedule::RetrySchedule,
    compaction_retries: compaction_retry::CompactionRetryState,
    worker_msg_tx: Option<crossbeam::channel::Sender<RuntimeMsg>>,
    write_stall_waiters: WriteStallWaiters,
}

struct AuthorityReadResources {
    snapshot_cache: Option<Arc<SnapshotCache>>,
    read_resources: Option<Arc<ReadResources>>,
    fencing: fencing::RuntimeFence,
    compaction_fence: compaction::CompactionPublicationFence,
    ddl_recovery: ddl_recovery::DdlRecovery,
}

struct ShutdownState {
    shutting_down: bool,
    shutdown_cloud_drain_timeout: Duration,
}

struct EventLoopDiagnostics {
    trace_enabled: bool,
    loop_debug: bool,
    loop_debug_wakes: u64,
    loop_debug_batch_total: u64,
}

/// Main synchronous event loop for the runtime.
///
/// Owns all actors and is responsible for routing inbound messages.
pub struct EventLoop {
    state: RuntimeState,
    observed_frontiers: Arc<crate::runtime::frontiers::ObservedDurabilityFrontiers>,
    observed_pending_cloud_uploads: Arc<crate::runtime::frontiers::ObservedPendingCloudUploads>,
    published_frontiers: cntryl_midge_core::types::DurabilityFrontiersSnapshot,
    published_pending_cloud_uploads: usize,
    actors: EventLoopActors,
    routing: RequestRouting,
    publication: PublicationCoordination,
    pipeline: PipelineCoordination,
    authority: AuthorityReadResources,
    shutdown: ShutdownState,
    diagnostics: EventLoopDiagnostics,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HandleOutcome {
    Continue,
    Break,
}

impl EventLoop {
    /// Route components that record on their own threads into this engine's
    /// counters, so its metrics snapshot reflects this engine alone.
    /// Also applies the WAL actor's replay limit, set at the same point.
    fn attach_engine_counters(
        state: &RuntimeState,
        wal_actor: &mut WalActor,
        config: &super::RuntimeConfig,
    ) {
        wal_actor.set_max_replayable_txn_bytes(config.max_replayable_txn_bytes);
        wal_actor.attach_counters(&state.diagnostics);
        if let Some(storage) = &config.hybrid_storage {
            state.diagnostics.attach(storage.counters());
        }
        if let Some(metadata) = &config.cloud_metadata_storage {
            state.diagnostics.attach(metadata.direct_upload_counters());
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        state: RuntimeState,
        trace_enabled: bool,
        router: Arc<ResponseRouter>,
        config: super::RuntimeConfig,
        flush_worker_mode: FlushWorkerMode,
    ) -> cntryl_midge_core::common::MidgeResult<Self> {
        let observed_frontiers =
            Arc::new(crate::runtime::frontiers::ObservedDurabilityFrontiers::new(
                cntryl_midge_core::types::DurabilityFrontiersSnapshot {
                    current_sequence: state.sequence,
                    wal_local_durable_seq: state.wal.frontiers.local_durable(),
                    wal_cloud_durable_seq: state.wal.frontiers.cloud_durable(),
                },
            ));
        let observed_pending_cloud_uploads =
            Arc::new(crate::runtime::frontiers::ObservedPendingCloudUploads::new(
                state.cloud.pending_uploads.len(),
            ));
        Self::new_with_observed_frontiers(
            state,
            trace_enabled,
            router,
            config,
            flush_worker_mode,
            observed_frontiers,
            observed_pending_cloud_uploads,
        )
    }

    pub(crate) fn new_with_observed_frontiers(
        mut state: RuntimeState,
        trace_enabled: bool,
        router: Arc<ResponseRouter>,
        config: super::RuntimeConfig,
        flush_worker_mode: FlushWorkerMode,
        observed_frontiers: Arc<crate::runtime::frontiers::ObservedDurabilityFrontiers>,
        observed_pending_cloud_uploads: Arc<crate::runtime::frontiers::ObservedPendingCloudUploads>,
    ) -> cntryl_midge_core::common::MidgeResult<Self> {
        let sealed_tail = Self::seal_recovered_tail(&mut state, &config)?;
        let (inline_flush_worker, worker_msg_tx) = (
            flush_worker_mode.is_inline(),
            flush_worker_mode.worker_msg_tx(),
        );
        let memory_mode = state.is_memory_mode();
        let recovered_cloud_wal = RecoveredCloudWalConfig::with_sealed_tail(&config, sealed_tail);
        Self::apply_runtime_state_config(&mut state, &config)?;

        let resources = resources::assemble_sst_resources(&state, memory_mode, &config);
        let sst_factory = resources.factory;
        let read_resources = resources.reads;
        state.writer_epoch = config.writer_epoch;
        state
            .sst_names
            .startup_floor_epoch
            .get_or_insert(config.writer_epoch);
        let (flush_completion_tx, flush_worker_result_rx) =
            crossbeam::channel::unbounded::<FlushWorkerResult>();
        let (compaction_publish_actor, compaction_publish_result_rx) =
            Self::create_compaction_publish_actor(inline_flush_worker)?;

        let (actors, durability) = Self::create_actors(
            &state,
            &config,
            sst_factory,
            read_resources.as_ref(),
            &flush_completion_tx,
            compaction_publish_actor,
            worker_msg_tx.clone(),
        )?;
        let mut background_compaction_schedule = crate::runtime::retry_schedule::RetrySchedule::new(
            BACKGROUND_COMPACTION_CHECK_INTERVAL,
        );
        background_compaction_schedule.defer();

        let (wal_commits, validation) = Self::coordinators(state.memory.as_ref());
        let mut event_loop = Self {
            state,
            observed_frontiers,
            observed_pending_cloud_uploads,
            published_frontiers: cntryl_midge_core::types::DurabilityFrontiersSnapshot::default(),
            published_pending_cloud_uploads: 0,
            actors,
            routing: RequestRouting::new(router, config.runtime_response_timeout),
            publication: PublicationCoordination {
                metadata_publication_lock: config.metadata_publication_lock.clone(),
                verification_barrier: VerificationBarrier::default(),
                publication_gate: ManifestPublicationGate::default(),
                compaction_publish_result_rx,
                deferred_compaction_result: None,
                compaction_publication: compaction::PublicationSlot::default(),
                flush_barrier_waiters: HashMap::new(),
            },
            pipeline: PipelineCoordination {
                wal_commits,
                memtable_apply: memtable_apply::MemtableApplyCoordinator::new(
                    config.memtable_apply_workers,
                ),
                validation,
                durability,
                wal_transition: crate::runtime::wal_transition::WalTransitionProtocol::new(),
                pending_cloud_seal: None,
                flush_worker_result_rx,
                deferred_flush_results: std::collections::VecDeque::new(),
                pending_flush_mirrors: std::collections::VecDeque::new(),
                inline_flush_worker,
                background_compaction_schedule,
                compaction_retries: compaction_retry::CompactionRetryState::default(),
                worker_msg_tx,
                write_stall_waiters: WriteStallWaiters::default(),
            },
            authority: AuthorityReadResources::new(read_resources, &config),
            shutdown: ShutdownState {
                shutting_down: false,
                shutdown_cloud_drain_timeout: config.shutdown_cloud_drain_timeout,
            },
            diagnostics: EventLoopDiagnostics::new(trace_enabled),
        };

        event_loop.finish_initialization(
            config.hybrid_storage,
            &recovered_cloud_wal,
            config.startup_scope.as_ref(),
        )?;
        event_loop.publish_progress_snapshots(true);

        Ok(event_loop)
    }

    fn create_actors(
        state: &RuntimeState,
        config: &super::RuntimeConfig,
        factory: Arc<dyn cntryl_midge_table::sst::SstFactory>,
        read_resources: Option<&Arc<ReadResources>>,
        flush_completion: &crossbeam::channel::Sender<FlushWorkerResult>,
        compaction_publish_actor: CompactionPublishActor,
        worker_msg_tx: Option<crossbeam::channel::Sender<RuntimeMsg>>,
    ) -> cntryl_midge_core::common::MidgeResult<(EventLoopActors, DurabilityCoordinator)> {
        let flush_memory = state.memory.as_ref().map_or_else(
            || {
                cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                    config.flush_memory_limit,
                )
            },
            |memory| memory.flush.clone(),
        );
        let flush_actor = FlushActor::new_with_worker_count(
            &state.fs,
            state.is_memory_mode(),
            &config.compression_policy,
            flush_completion,
            &flush_memory,
            state.write_pressure.admission.limiter().as_ref(),
            config.flush_concurrency,
        )?;
        let wal_actor = Self::open_and_configure_wal_actor(state, config, read_resources)?;
        let mut gc_actor = GcActor::with_retry_policy(config.retry_policy);
        gc_actor.set_retry_notifier(worker_msg_tx);
        gc_actor.set_metadata_publication_lock(config.metadata_publication_lock.clone());
        let durability =
            Self::create_durability_coordinator(&wal_actor, state.wal.open_segment(), config);
        let compaction_actor = Self::create_compaction_actor(
            factory,
            config,
            state.diagnostics.grandparent_overlap_roll_counter(),
            state.memory.as_ref(),
        )?;
        #[cfg(feature = "otel")]
        state
            .write_pressure
            .admission
            .set_level_config(compaction_actor.level_config());
        Ok((
            EventLoopActors {
                flush_actor,
                compaction_actor,
                compaction_publish_actor,
                wal_actor,
                gc_actor,
                manifest_actor: ManifestActor::new(),
                cloud_coordinator: CloudCoordinator::new(config),
            },
            durability,
        ))
    }

    fn coordinators(
        memory: Option<&crate::runtime::memory::EngineMemory>,
    ) -> (
        wal_pipeline::WalCommitPipeline,
        validation::ValidationCoordinator,
    ) {
        let Some(memory) = memory else {
            return Default::default();
        };
        (
            wal_pipeline::WalCommitPipeline::with_budgets(
                memory.wal.child(wal_pipeline::MAX_INFLIGHT_GROUP_BYTES),
                memory
                    .foreground
                    .child(wal_pipeline::MAX_INFLIGHT_GROUP_BYTES),
            ),
            validation::ValidationCoordinator::from_foreground(&memory.foreground),
        )
    }

    fn publish_progress_snapshots(&mut self, force_publish: bool) {
        let frontiers = cntryl_midge_core::types::DurabilityFrontiersSnapshot {
            current_sequence: self.state.sequence,
            wal_local_durable_seq: self.state.wal.frontiers.local_durable(),
            wal_cloud_durable_seq: self.state.wal.frontiers.cloud_durable(),
        };
        if force_publish || frontiers != self.published_frontiers {
            self.observed_frontiers.publish(frontiers);
            self.published_frontiers = frontiers;
        }

        #[cfg(feature = "otel")]
        self.state.diagnostics.memory_pools().publish_memtable(
            self.state.total_memtable_bytes,
            self.state.total_memtable_hard_limit(),
        );

        let pending_cloud_uploads = self.state.cloud.pending_uploads.len();
        if force_publish || pending_cloud_uploads != self.published_pending_cloud_uploads {
            self.observed_pending_cloud_uploads
                .publish(pending_cloud_uploads);
            self.published_pending_cloud_uploads = pending_cloud_uploads;
        }
    }

    fn finish_initialization(
        &mut self,
        hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
        recovered_cloud_wal: &RecoveredCloudWalConfig,
        startup_scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if let Some(storage) = hybrid_storage {
            if storage.wal_control_headroom() != 0 {
                let bytes = self
                    .state
                    .local_directory_bytes_within(cntryl_midge_durability::wal::WAL_DIR)?;
                storage.reconcile_wal_bytes(bytes);
                self.state
                    .wal
                    .history
                    .set_storage_budget(Arc::clone(&storage));
            }
            self.set_hybrid_storage(storage);
        }
        self.initialize_recovered_cloud_wal(recovered_cloud_wal, startup_scope)?;
        if self.actors.cloud_coordinator.hybrid_storage.is_some() {
            // Nothing owed may already cover every record below the open
            // segment.
            let durable = self.state.wal.frontiers.cloud_durable();
            self.state.wal.advance_cloud_through(durable);
        }
        Ok(())
    }

    /// The compaction publisher shares the flush worker's inline mode so
    /// deterministic tests run every publication phase on the calling thread.
    fn create_compaction_publish_actor(
        inline: bool,
    ) -> cntryl_midge_core::common::MidgeResult<(
        CompactionPublishActor,
        crossbeam::channel::Receiver<CompactionPublishCompletion>,
    )> {
        let (completion_tx, completion_rx) = crossbeam::channel::unbounded();
        Ok((
            CompactionPublishActor::new(completion_tx, inline)?,
            completion_rx,
        ))
    }

    fn create_durability_coordinator(
        wal_actor: &WalActor,
        initial_segment_id: u64,
        config: &super::RuntimeConfig,
    ) -> DurabilityCoordinator {
        let is_cloud_async = wal_actor.is_cloud_async();
        let initial_durability_key = if is_cloud_async {
            initial_segment_id
        } else {
            0
        };
        DurabilityCoordinator::new_with_retry_policy(
            initial_durability_key,
            is_cloud_async,
            config.cloud_runtime_policy.clone(),
            config.retry_policy,
        )
    }

    fn create_compaction_actor(
        sst_factory: Arc<dyn cntryl_midge_table::sst::SstFactory>,
        config: &super::RuntimeConfig,
        grandparent_overlap_rolls: Arc<std::sync::atomic::AtomicU64>,
        memory: Option<&crate::runtime::memory::EngineMemory>,
    ) -> cntryl_midge_core::common::MidgeResult<CompactionActor> {
        let mut compaction_config = crate::compaction::LeveledCompactionConfig {
            l0_file_count_threshold: config.l0_compaction_trigger.max(1),
            ..Default::default()
        };
        config.compaction_levels.apply_to(&mut compaction_config);
        let mut actor = CompactionActor::new_with_config(sst_factory, compaction_config);
        actor.set_grandparent_overlap_roll_counter(grandparent_overlap_rolls);
        actor.set_execution_limits(config.target_sst_size, config.compaction_memory_limit);
        if let Some(memory) = memory {
            actor.attach_memory(memory.compaction.clone());
        }
        actor.configure_concurrency(config.compaction_concurrency)?;
        actor.configure_work_target(config.hybrid_storage.as_ref().map(|storage| {
            storage.as_ref() as &dyn crate::runtime::actors::compaction::CompactionStorage
        }));
        Ok(actor)
    }

    /// Wires the WAL actor to the engine: its counters, the read caches its
    /// transaction validation reads through, and the leader store it
    /// validates the writer epoch against at sync boundaries. Manifest and
    /// intent writes run under the same authority as WAL writes.
    fn configure_wal_actor(
        state: &RuntimeState,
        wal_actor: &mut WalActor,
        config: &super::RuntimeConfig,
        read_resources: Option<&Arc<ReadResources>>,
    ) {
        Self::attach_engine_counters(state, wal_actor, config);
        wal_actor.set_read_resources(read_resources.cloned());
        wal_actor.set_lease_validity(config.lease_validity.clone());
        wal_actor.set_sync_floor(config.wal_sync_floor);
        if let Some(store) = config.leader_store.clone() {
            wal_actor.set_leader_store(store, config.leader_holder_id.clone().unwrap_or_default());
        }
        state
            .manifest_store
            .set_write_authority(wal_actor.write_authority());
    }

    fn open_and_configure_wal_actor(
        state: &RuntimeState,
        config: &super::RuntimeConfig,
        read_resources: Option<&Arc<ReadResources>>,
    ) -> cntryl_midge_core::common::MidgeResult<WalActor> {
        let mut wal_actor = WalActor::open(
            state,
            config.wal_durability_policy,
            config.wal_batch_config,
            config.writer_epoch,
            config.storage_io_timeout,
        )?;
        Self::configure_wal_actor(state, &mut wal_actor, config, read_resources);
        Ok(wal_actor)
    }

    /// Seals the recovered tail before admission so reserved sequences are never
    /// reused (#843), after refusing a store deeper than the configured levels.
    fn seal_recovered_tail(
        state: &mut RuntimeState,
        config: &super::RuntimeConfig,
    ) -> cntryl_midge_core::common::MidgeResult<Option<crate::runtime::wal_history::SealedSegment>>
    {
        Self::check_existing_levels(state, &config.compaction_levels)?;
        state.begin_wal_epoch(config.writer_epoch)
    }

    /// Refuses to open a store whose SSTs sit deeper than the configured
    /// `max_levels`; nothing is modified before this check.
    fn check_existing_levels(
        state: &RuntimeState,
        levels: &crate::config::CompactionLevelConfig,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let deepest = state.manifest.files.iter().map(|file| file.level).max();
        match deepest {
            Some(deepest) if usize::try_from(deepest).map_or(true, |d| d >= levels.max_levels) => {
                Err(cntryl_midge_core::common::MidgeError::InvalidArgument(format!(
                    "store holds SSTs at level {deepest}, which is not below configured compaction max_levels {}",
                    levels.max_levels
                )))
            }
            _ => Ok(()),
        }
    }

    fn apply_runtime_state_config(
        state: &mut RuntimeState,
        config: &super::RuntimeConfig,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        state.install_ttl_clock(Arc::clone(&config.ttl_clock));
        state.limits.eventual_flush_segment_gap =
            config.cloud_runtime_policy.eventual_flush_segment_gap;
        state.set_compaction_enabled(config.background_compaction);
        state.limits.l0_compaction_trigger = config.l0_compaction_trigger.max(1);
        config.write_backpressure.validate(
            state.l0_hard_ceiling(),
            state.limits.memtable_flush_threshold.saturating_mul(2),
        )?;
        state
            .write_pressure
            .admission
            .configure(&config.write_backpressure);
        Ok(())
    }

    fn initialize_recovered_cloud_wal(
        &mut self,
        config: &RecoveredCloudWalConfig,
        startup_scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        check_startup_scope(startup_scope, "recovered cloud WAL initialization")?;
        let remote_segments = &config.remote_segments;
        let local_segments = &config.local_segments;
        if remote_segments.is_empty() && local_segments.is_empty() {
            return Ok(());
        }
        if !self.actors.wal_actor.is_cloud_async() {
            return Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(
                "cloud WAL recovery obligations installed outside CloudAsync mode".to_string(),
            ));
        }
        self.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .ok_or_else(|| {
                cntryl_midge_core::common::MidgeError::RecoveryFailed(
                    "cloud WAL recovery requires hybrid storage".to_string(),
                )
            })?;

        let mut recovered_segments = remote_segments.clone();
        for (&segment_id, &segment) in local_segments {
            check_startup_scope(startup_scope, "recovered cloud WAL identities")?;
            if let Some(remote_segment) = recovered_segments.insert(segment_id, segment) {
                return Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(format!(
                    "WAL segment {segment_id} is both remote and local-only during recovery: remote max {}, local max {}",
                    remote_segment.max_sequence,
                    segment.max_sequence
                )));
            }
        }
        for (&segment_id, segment) in &recovered_segments {
            check_startup_scope(startup_scope, "recovered cloud WAL obligations")?;
            self.pipeline
                .durability
                .record_cloud_segment_inflight(segment_id, segment.max_sequence);
            self.pipeline.wal_transition.register_recovered(
                segment_id,
                segment.max_sequence,
                remote_segments.contains_key(&segment_id),
            );
        }

        let initially_durable = self
            .pipeline
            .durability
            .contiguous_acked_cloud_segments(self.actors.cloud_coordinator.cloud_wal.acks())
            .map_err(|refusal| {
                cntryl_midge_core::common::MidgeError::RecoveryFailed(refusal.to_string())
            })?;
        check_startup_scope(startup_scope, "recovered cloud WAL acknowledgement")?;
        if let Some(durable) = initially_durable.last() {
            self.state.wal.advance_cloud_through(durable.max_sequence);
        }
        for cntryl_midge_durability::wal::publish::OwedSegment { segment_id, .. } in
            initially_durable
        {
            check_startup_scope(startup_scope, "recovered durable cloud WAL")?;
            self.pipeline
                .wal_transition
                .note_cloud_durable(segment_id)?;
            self.pipeline.durability.retire_cloud_segment(segment_id);
            self.retire_cloud_local_wal(segment_id, coordination::LocalRetirement::CLOUD_DURABLE)?;
        }

        for (&segment_id, segment) in local_segments {
            check_startup_scope(startup_scope, "recovered cloud WAL upload backlog")?;
            self.actors
                .cloud_coordinator
                .cloud_wal
                .queue_sealed(segment_id, segment.max_sequence);
        }
        if config.upload_at_open {
            // The open fails rather than serve without the writer authority
            // these uploads need; the sealed tail stays owed to the cloud.
            let deadline = startup_scope.map_or_else(
                || {
                    cntryl_midge_core::common::OperationDeadline::from_budget(
                        self.routing.runtime_response_timeout,
                    )
                },
                cntryl_midge_core::common::DeadlineScope::deadline,
            );
            self.try_drain_cloud_wal_upload_backlog_within(&deadline)?;
        }

        check_startup_scope(startup_scope, "recovered cloud WAL completion")?;
        Ok(())
    }

    pub fn set_hybrid_storage(&mut self, storage: Arc<cntryl_midge_storage::HybridStorage>) {
        self.actors
            .compaction_actor
            .configure_work_target(Some(storage.as_ref()));
        let memory = storage
            .configure_maintenance_memory(self.actors.compaction_actor.compaction_memory_limit());
        self.publication
            .metadata_publication_lock
            .configure_capture_memory(memory);
        self.actors
            .wal_actor
            .set_storage_budget(Arc::clone(&storage));
        self.actors.cloud_coordinator.attach_hybrid_storage(storage);
    }

    /// Returns an error if the lease has been lost (heartbeat detected failure)
    /// or a column-family change is unsettled.
    fn check_lease_health(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_accepted_work_authority()?;
        self.authority.fencing.check_health()
    }

    /// Whether work accepted earlier may still finish. An unsettled
    /// column-family change refuses new work only.
    fn check_accepted_work_authority(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.state.partial_apply_prefix || self.pipeline.memtable_apply.terminal_prefix() {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "a memtable group has an unknown applied prefix; restart before admitting writes"
                    .into(),
            ));
        }
        self.authority.fencing.check_lease()
    }

    fn local_ddl_requires_restart(&self) -> bool {
        self.authority.fencing.ddl_authority_ambiguous
            && self.actors.cloud_coordinator.hybrid_storage.is_none()
    }

    fn validate_runtime_writer_lease_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.authority.fencing.validate_within(deadline)
    }

    /// Validate the writer for sealing and uploading writes it has accepted.
    fn validate_accepted_wal_authority_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.authority.fencing.validate_lease_within(deadline)
    }

    /// Deadline for a routed request that began waiting in `RuntimeHandle`.
    ///
    /// A missing route means the caller already abandoned the request, not
    /// that accepted caller-owned work should receive an unbounded budget.
    pub(super) fn registered_request_deadline(
        &self,
        request_id: u64,
    ) -> cntryl_midge_core::common::OperationDeadline {
        self.routing.request_deadline(request_id)
    }

    /// Budget for cloud work the event loop performs on its own thread.
    ///
    /// Anything this thread waits for blocks every read, write, ack and
    /// shutdown behind it, so it gets the same budget the runtime promises
    /// its callers rather than waiting indefinitely.
    pub(super) fn event_loop_cloud_deadline(&self) -> cntryl_midge_core::common::OperationDeadline {
        cntryl_midge_core::common::OperationDeadline::from_budget(
            self.routing.runtime_response_timeout,
        )
    }

    /// Set the snapshot cache for read-path bypass.
    pub fn set_snapshot_cache(&mut self, cache: Arc<SnapshotCache>) {
        self.authority.snapshot_cache = Some(cache);
        // Publish initial snapshot from current state
        self.publish_snapshot();
        self.publish_family_catalog();
    }

    /// Bytes that wait for a compaction, from the current manifest.
    pub(super) fn estimated_pending_compaction_bytes(&self) -> u64 {
        // A dropped family's SSTs may remain pinned for old snapshots,
        // but they can no longer be compacted and must not stall writers.
        self.actors
            .compaction_actor
            .level_config()
            .estimated_pending_bytes(
                self.state
                    .manifest
                    .files
                    .iter()
                    .filter(|file| self.state.column_families.contains_key(&file.cf_id)),
            )
    }

    /// Publish current state to the lock-free snapshot cache.
    ///
    /// Called after writes, flushes, and CF lifecycle events so that
    /// `begin_tx` can capture snapshots without event loop round-trip.
    #[inline]
    pub(super) fn publish_snapshot(&self) {
        if self.state.write_pressure.admission.tracks_pending_bytes() {
            self.state
                .write_pressure
                .admission
                .update_manifest(self.estimated_pending_compaction_bytes());
        }
        if self.state.write_pressure.admission.enabled()
            || self.state.write_pressure.admission.tracks_background_io()
        {
            self.state
                .write_pressure
                .admission
                .retain_families(|cf| self.state.column_families.contains_key(&cf));
            for &cf_id in self.state.column_families.keys() {
                self.publish_write_pressure(cf_id);
            }
        }
        let Some(cache) = &self.authority.snapshot_cache else {
            return;
        };

        for &cf_id in self.state.column_families.keys() {
            self.publish_family_snapshot(cache, cf_id);
        }
        cache.retain_families(|cf_id| self.state.column_families.contains_key(&cf_id));
        cache.finish_publication(self.state.applied_sequence);

        if let Some(read_resources) = &self.authority.read_resources {
            // Live names change only when the manifest is rebuilt into the
            // view cache; plain write batches never need to prune.
            let rebuilt = self.state.manifest.take_rebuilt_live_names();
            if let Some(live_names) = rebuilt {
                read_resources.prune_to_live_ssts(&live_names);
            }
        }
    }

    /// Publish committed DDL visibility separately from caller responses.
    pub(super) fn publish_family_catalog(&self) {
        let Some(cache) = &self.authority.snapshot_cache else {
            return;
        };
        let mut families = HashMap::with_capacity(self.state.column_families.len());
        if self.state.column_families.contains_key(&0) {
            families.insert(0, "default".to_string());
        }
        families.extend(
            self.state
                .manifest
                .column_families
                .iter()
                .filter(|cf| {
                    cf.deleted_at.is_none() && self.state.column_families.contains_key(&cf.id)
                })
                .map(|cf| (cf.id, cf.name.clone())),
        );
        cache.publish_family_catalog(families);
    }

    /// Ordinary commits update only their families. Lifecycle and manifest
    /// publication use the full pass above, retaining unchanged source Arcs.
    pub(super) fn publish_snapshots_for(
        &self,
        cf_ids: &[cntryl_midge_core::types::ColumnFamilyId],
    ) {
        for &cf_id in cf_ids {
            self.publish_write_pressure(cf_id);
        }
        let Some(cache) = &self.authority.snapshot_cache else {
            return;
        };
        for &cf_id in cf_ids {
            self.publish_family_snapshot(cache, cf_id);
        }
        cache.finish_publication(self.state.applied_sequence);
    }

    fn publish_write_pressure(&self, cf_id: u32) {
        let admission = &self.state.write_pressure.admission;
        if admission.enabled() {
            admission.update_family(
                cf_id,
                self.state.l0_slot_usage(cf_id),
                self.state.total_memtable_bytes,
            );
        }
        if admission.tracks_background_io() {
            admission.update_urgent(cf_id, self.state.should_hard_stall_writes(cf_id));
        }
    }

    fn publish_family_snapshot(&self, cache: &SnapshotCache, cf_id: u32) {
        let Some(cf_state) = self.state.column_families.get(&cf_id) else {
            return;
        };
        let sst_view = self.state.manifest.read_view_for(cf_id);
        let snapshot = cache
            .load_family(cf_id)
            .map(|(_, snapshot)| snapshot)
            .filter(|snapshot| {
                snapshot.has_sources(&cf_state.memtable, &cf_state.immutable_memtables, &sst_view)
            })
            .unwrap_or_else(|| {
                Arc::new(ReadSnapshot::new_with_view_resources(
                    cf_id,
                    cf_state.memtable.clone(),
                    cf_state.immutable_memtables.clone(),
                    sst_view,
                    Arc::clone(&self.state.fs),
                    std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
                    self.state.is_memory_mode(),
                    self.state.observed_time_millis(),
                    self.authority.read_resources.clone(),
                ))
            });
        cache.publish_family(cf_id, self.state.applied_sequence, snapshot);
    }

    #[cfg(test)]
    fn publish_flushed_sst(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_name: &str,
        sequence: u64,
        file_meta: Option<cntryl_midge_durability::metadata::intent::FileMeta>,
        _frozen_memtable: Option<&std::sync::Arc<cntryl_midge_table::memtable::SkipListMemtable>>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let Some(file_meta) = file_meta else {
            return Ok(());
        };
        self.state.commit_flush_publication_for(
            crate::runtime::state::FlushManifestPublication {
                origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                cf_id,
                sequence,
                file_meta: &file_meta,
                next_sst_seq: self
                    .state
                    .manifest
                    .next_sst_seqs
                    .get(&cf_id)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1),
                require_snapshot: false,
            },
        )?;
        self.state.transition_flush_publication_intent(
            sst_name,
            cntryl_midge_durability::metadata::intent::PublicationPhase::ManifestPublished,
        )?;
        crate::runtime::actors::ManifestActor::persist(&mut self.state)?;
        self.state.clear_flush_publication_intent(sst_name)?;
        let deadline = self.event_loop_cloud_deadline();
        self.mirror_metadata_after_local_commit_within("test flush publication", &deadline)?;
        self.publish_snapshot();
        self.schedule_compaction_after_flush_publication(sst_name);
        self.prune_cloud_wal_segments_covered_by_manifest();
        tracing::debug!(cf_id, sst_name, "test flush publication completed");
        Ok(())
    }

    pub(super) fn register_inline_response(
        &self,
        request_id: u64,
        response_tx: Sender<RuntimeResponse>,
    ) {
        self.routing
            .register_inline_response(request_id, response_tx);
    }

    /// Helper: deliver a `RuntimeResponse` to the requester.
    #[inline]
    pub(super) fn respond(&self, request_id: u64, resp: RuntimeResponse) {
        self.routing.respond(request_id, resp);
        cntryl_midge_core::failpoints::fail_point!("midge::runtime::after_response");

        // Optional trace
        if self.diagnostics.trace_enabled {
            tracing::trace!(request_id, "response routed");
        }
    }

    pub(super) fn retry_gc(&mut self) -> HandleOutcome {
        self.state.snapshot_pins.begin_queued_gc_retry();
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(
            self.routing.runtime_response_timeout,
        );
        gc::GcCoordinator::retry_within(self, &deadline)
    }

    pub(super) fn retry_gc_within(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> HandleOutcome {
        gc::GcCoordinator::retry_within(self, deadline)
    }
}

fn check_startup_scope(
    scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    context: &str,
) -> cntryl_midge_core::common::MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check(context))
}

#[cfg(test)]
pub(super) mod tests;

#[cfg(test)]
mod cloud_work_target_tests;
