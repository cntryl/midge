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

mod cloud_integration;
mod cloud_memtable_admission;
mod compaction;
mod compaction_retry;
mod confirmations;
mod control;
mod coordination;
mod dispatch;
mod durability_sync;
mod fencing;
mod flush;
mod flush_pipeline;
mod groups;
mod manifest;
mod memtable_apply;
mod parked_commits;
mod read_path;
mod scheduler;
mod settle;
mod shutdown;
mod snapshot;
mod submission_order;
mod validation;
mod verification;
mod wal;
mod wal_pipeline;
mod wal_transition;
mod write_batch;

use crossbeam::channel::Sender;
use std::cell::RefCell;
use std::collections::HashMap;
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

const BACKGROUND_COMPACTION_CHECK_INTERVAL: Duration = Duration::from_secs(30);

use super::actors::{CompactionActor, FlushActor, WalActor};
use super::durability::DurabilityCoordinator;
use super::snapshot_cache::SnapshotCache;
use super::state::RuntimeState;
use super::{ResponseRouter, RuntimeMsg, RuntimeResponse};
use crate::diagnostics::RuntimeDiagnostics;
use crate::runtime::actors::compaction::publication::{
    CompactionPublishActor, CompactionPublishCompletion,
};
use crate::runtime::actors::flush::FlushWorkerResult;

use coordination::{
    ManifestPublicationGate, SegmentCommitLinks, VerificationBarrier, WriteStallWaiters,
};

struct EventLoopActors {
    flush_actor: FlushActor,
    compaction_actor: CompactionActor,
    compaction_publisher: CompactionPublishActor,
    wal_actor: WalActor,
}

struct RequestRouting {
    router: Arc<ResponseRouter>,
    inline_responses: RefCell<HashMap<u64, Sender<RuntimeResponse>>>,
    pending_msg: Option<RuntimeMsg>,
    runtime_response_timeout: Duration,
}

struct PublicationCoordination {
    /// Holds what a publication worker owns until its completion.
    capture_memory: cntryl_midge_core::common::resource_budget::ResourceBudget,
    verification_barrier: VerificationBarrier,
    publication_gate: ManifestPublicationGate,
    compaction_publish_result_rx: crossbeam::channel::Receiver<CompactionPublishCompletion>,
    deferred_compaction_result: Option<CompactionPublishCompletion>,
    compaction_publication: compaction::PublicationSlot<compaction::PendingCompactionPublication>,
    flush_barrier_waiters:
        HashMap<cntryl_midge_core::types::ColumnFamilyId, Vec<flush::FlushBarrierWaiter>>,
}

struct PipelineCoordination {
    storage_io_timeout: Duration,
    compression: cntryl_midge_core::codec::CompressionPolicy,
    wal_commits: wal_pipeline::WalCommitPipeline,
    memtable_apply: memtable_apply::MemtableApplyCoordinator,
    validation: validation::ValidationCoordinator,
    durability: DurabilityCoordinator,
    wal_transition: crate::runtime::wal_transition::WalTransitionProtocol,
    pending_cloud_seal: Option<cloud_integration::sealing::PendingCloudSeal>,
    selected_publication: Option<cloud_integration::sealing::SelectedPublication>,
    /// The newest segments sealed behind `selected_publication`.
    private_cut: Option<cloud_integration::sealing::SealedBehind>,
    /// The newest sealed segment that the WAL's own memory cannot upload.
    oversized_segment: Option<u64>,
    flush_worker_result_rx: crossbeam::channel::Receiver<FlushWorkerResult>,
    deferred_flush_results: std::collections::VecDeque<FlushWorkerResult>,
    /// Commits of each WAL segment, linked to the span that publishes it.
    commit_links: SegmentCommitLinks,
    inline_flush_worker: bool,
    background_compaction_schedule: crate::runtime::retry_schedule::RetrySchedule,
    compaction_retries: compaction_retry::CompactionRetryState,
    worker_msg_tx: Option<crossbeam::channel::Sender<RuntimeMsg>>,
    write_stall_waiters: WriteStallWaiters,
}

struct AuthorityReadResources {
    snapshot_cache: Option<Arc<SnapshotCache>>,
    read_diagnostics: Option<Arc<RuntimeDiagnostics>>,
    fencing: fencing::RuntimeFence,
    compaction_fence: compaction::CompactionPublicationFence,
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
    settle: settle::OpenCommits,
    parked: parked_commits::ParkedCommits,
    submission_order: submission_order::SubmissionOrder,
    confirmations: confirmations::Confirmations,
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
        if let Some(storage) = &config.local_storage {
            wal_actor.set_local_budget(storage.clone());
        }
        wal_actor.set_max_replayable_txn_bytes(config.max_replayable_txn_bytes);
        wal_actor.attach_counters(&state.diagnostics);
        if let Some(owner) = state.wal.cloud_owner() {
            for uploads in owner.upload_counters() {
                state.diagnostics.attach(&uploads);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        state: RuntimeState,
        trace_enabled: bool,
        router: Arc<ResponseRouter>,
        config: &super::RuntimeConfig,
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
        let observed_pending_cloud_uploads = Arc::new(
            crate::runtime::frontiers::ObservedPendingCloudUploads::new(0),
        );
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
        config: &super::RuntimeConfig,
        flush_worker_mode: FlushWorkerMode,
        observed_frontiers: Arc<crate::runtime::frontiers::ObservedDurabilityFrontiers>,
        observed_pending_cloud_uploads: Arc<crate::runtime::frontiers::ObservedPendingCloudUploads>,
    ) -> cntryl_midge_core::common::MidgeResult<Self> {
        Self::begin_recovered_epoch(&mut state, config)?;
        let (inline_flush_worker, worker_msg_tx) = (
            flush_worker_mode.is_inline(),
            flush_worker_mode.worker_msg_tx(),
        );
        Self::apply_runtime_state_config(&mut state, config)?;

        // Memory mode reads no SSTs, so its snapshots count on their own.
        let read_diagnostics = (!state.is_memory_mode()).then(|| Arc::clone(&state.diagnostics));
        state.writer_epoch = config.writer_epoch;
        let (flush_completion_tx, flush_worker_result_rx) =
            crossbeam::channel::unbounded::<FlushWorkerResult>();
        let (compaction_publish_actor, compaction_publish_result_rx) =
            Self::create_compaction_publish_actor(inline_flush_worker)?;

        let (actors, durability) = Self::create_actors(
            &state,
            config,
            read_diagnostics.as_ref(),
            &flush_completion_tx,
            compaction_publish_actor,
        )?;
        let mut background_compaction_schedule = crate::runtime::retry_schedule::RetrySchedule::new(
            BACKGROUND_COMPACTION_CHECK_INTERVAL,
        );
        background_compaction_schedule.defer();

        let (wal_commits, validation) = Self::coordinators(state.memory.as_ref());
        let capture_memory = Self::capture_memory(state.memory.as_ref());
        let mut event_loop = Self {
            state,
            observed_frontiers,
            observed_pending_cloud_uploads,
            published_frontiers: cntryl_midge_core::types::DurabilityFrontiersSnapshot::default(),
            published_pending_cloud_uploads: 0,
            actors,
            routing: RequestRouting::new(router, config.runtime_response_timeout),
            publication: PublicationCoordination {
                capture_memory,
                verification_barrier: VerificationBarrier::default(),
                publication_gate: ManifestPublicationGate::default(),
                compaction_publish_result_rx,
                deferred_compaction_result: None,
                compaction_publication: compaction::PublicationSlot::default(),
                flush_barrier_waiters: HashMap::new(),
            },
            pipeline: PipelineCoordination {
                storage_io_timeout: config.storage_io_timeout,
                compression: config.compression_policy.clone(),
                wal_commits,
                memtable_apply: memtable_apply::MemtableApplyCoordinator::new(
                    config.memtable_apply_workers,
                ),
                validation,
                durability,
                wal_transition: crate::runtime::wal_transition::WalTransitionProtocol::new(),
                pending_cloud_seal: None,
                selected_publication: None,
                private_cut: None,
                oversized_segment: None,
                flush_worker_result_rx,
                deferred_flush_results: std::collections::VecDeque::new(),
                commit_links: SegmentCommitLinks::default(),
                inline_flush_worker,
                background_compaction_schedule,
                compaction_retries: compaction_retry::CompactionRetryState::default(),
                worker_msg_tx,
                write_stall_waiters: WriteStallWaiters::default(),
            },
            authority: AuthorityReadResources::new(read_diagnostics, config),
            settle: settle::OpenCommits::default(),
            parked: parked_commits::ParkedCommits::default(),
            submission_order: submission_order::SubmissionOrder::default(),
            confirmations: confirmations::Confirmations::default(),
            shutdown: ShutdownState {
                shutting_down: false,
                shutdown_cloud_drain_timeout: config.shutdown_cloud_drain_timeout,
            },
            diagnostics: EventLoopDiagnostics::new(trace_enabled),
        };

        event_loop.finish_initialization(config.startup_scope.as_ref())?;
        event_loop.publish_progress_snapshots(true);

        Ok(event_loop)
    }

    fn create_actors(
        state: &RuntimeState,
        config: &super::RuntimeConfig,
        read_diagnostics: Option<&Arc<RuntimeDiagnostics>>,
        flush_completion: &crossbeam::channel::Sender<FlushWorkerResult>,
        compaction_publish_actor: CompactionPublishActor,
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
            flush_completion,
            &flush_memory,
            config.flush_concurrency,
        )?;
        let wal_actor = Self::open_and_configure_wal_actor(state, config, read_diagnostics)?;
        let durability = Self::create_durability_coordinator(
            &wal_actor,
            &state.wal,
            config,
            state.memory.as_ref(),
        );
        let compaction_actor = Self::create_compaction_actor(
            config,
            state.diagnostics.grandparent_overlap_roll_counter(),
            state.memory.as_ref(),
            state.cloud_selection().map_or(usize::MAX, |selection| {
                selection.compaction_output_limit(config.compaction_memory_limit)
            }),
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
                compaction_publisher: compaction_publish_actor,
                wal_actor,
            },
            durability,
        ))
    }

    /// Reservations contend with running compactions, so a refusal waits for
    /// their memory instead of failing an accepted publication.
    fn capture_memory(
        memory: Option<&crate::runtime::memory::EngineMemory>,
    ) -> cntryl_midge_core::common::resource_budget::ResourceBudget {
        use cntryl_midge_core::common::resource_budget::ResourceBudget;
        memory
            .map_or_else(
                || ResourceBudget::new(crate::compaction::DEFAULT_COMPACTION_MEMORY_LIMIT),
                |memory| memory.compaction.clone(),
            )
            .with_owner("metadata publication")
            .with_contention_errors()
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

        let pending_cloud_uploads = self.pipeline.durability.inflight_segments();
        if force_publish || pending_cloud_uploads != self.published_pending_cloud_uploads {
            self.observed_pending_cloud_uploads
                .publish(pending_cloud_uploads);
            self.published_pending_cloud_uploads = pending_cloud_uploads;
        }
    }

    fn finish_initialization(
        &mut self,
        startup_scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if let Some(owner) = self.state.wal.cloud_owner() {
            check_startup_scope(startup_scope, "private WAL initialization")?;
            owner.check(&self.state.fs, self.state.writer_epoch)?;
            return self.actors.wal_actor.check_cloud_position(&self.state);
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
        wal: &crate::runtime::state::WalState,
        config: &super::RuntimeConfig,
        memory: Option<&crate::runtime::memory::EngineMemory>,
    ) -> DurabilityCoordinator {
        let is_cloud_async = wal_actor.is_cloud_async();
        let initial_durability_key = if is_cloud_async {
            wal.open_segment()
        } else {
            // A selected WAL rejects zero as a missing barrier. Start the
            // coordinator at one so waiters, tickets and receipts agree.
            u64::from(wal.selected.is_some())
        };
        let mut durability = DurabilityCoordinator::new_with_retry_policy(
            initial_durability_key,
            is_cloud_async,
            config.cloud_runtime_policy.clone(),
            config.retry_policy,
        );
        if let Some(memory) = memory {
            durability.limit_segment_bytes(memory.wal_segment_limit);
        }
        durability
    }

    fn create_compaction_actor(
        config: &super::RuntimeConfig,
        grandparent_overlap_rolls: Arc<std::sync::atomic::AtomicU64>,
        memory: Option<&crate::runtime::memory::EngineMemory>,
        output_limit: usize,
    ) -> cntryl_midge_core::common::MidgeResult<CompactionActor> {
        let mut compaction_config = crate::compaction::LeveledCompactionConfig {
            l0_file_count_threshold: config.l0_compaction_trigger.max(1),
            ..Default::default()
        };
        config.compaction_levels.apply_to(&mut compaction_config);
        let mut actor = CompactionActor::new_with_config(compaction_config);
        actor.set_grandparent_overlap_roll_counter(grandparent_overlap_rolls);
        actor.set_execution_limits(
            config.target_sst_size.min(output_limit),
            config.compaction_memory_limit,
        );
        if let Some(memory) = memory {
            actor.attach_memory(memory.compaction.clone());
        }
        actor.configure_concurrency(config.compaction_concurrency)?;
        actor.configure_work_target();
        Ok(actor)
    }

    /// Wires the WAL actor to the engine: its counters, the diagnostics its
    /// transaction validation reports to, and the leader store it
    /// validates the writer epoch against at sync boundaries.
    fn configure_wal_actor(
        state: &RuntimeState,
        wal_actor: &mut WalActor,
        config: &super::RuntimeConfig,
        read_diagnostics: Option<&Arc<RuntimeDiagnostics>>,
    ) {
        Self::attach_engine_counters(state, wal_actor, config);
        wal_actor.set_read_diagnostics(read_diagnostics.cloned());
        wal_actor.set_lease_validity(config.lease_validity.clone());
        if let Some(store) = config.leader_store.clone() {
            wal_actor.set_leader_store(store, config.leader_holder_id.clone().unwrap_or_default());
        }
    }

    fn open_and_configure_wal_actor(
        state: &RuntimeState,
        config: &super::RuntimeConfig,
        read_diagnostics: Option<&Arc<RuntimeDiagnostics>>,
    ) -> cntryl_midge_core::common::MidgeResult<WalActor> {
        let mut wal_actor = WalActor::open(
            state,
            config.wal_durability_policy,
            config.wal_batch_config,
            config.writer_epoch,
            config.storage_io_timeout,
        )?;
        Self::configure_wal_actor(state, &mut wal_actor, config, read_diagnostics);
        Ok(wal_actor)
    }

    /// Refuse a store deeper than the configured levels before the writer
    /// changes anything.
    fn begin_recovered_epoch(
        state: &mut RuntimeState,
        config: &super::RuntimeConfig,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        Self::check_existing_levels(state, &config.compaction_levels)?;
        let private = state.wal.cloud_owner().is_some();
        let cloud_async = state.wal.selected.is_some()
            && config.wal_durability_policy
                == cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync;
        if private != cloud_async {
            return Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(
                "private WAL requires a cloud writer".into(),
            ));
        }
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

    /// Returns an error if the lease has been lost (heartbeat detected failure)
    /// or a column-family change is unsettled.
    fn check_lease_health(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_accepted_work_authority()?;
        self.authority.fencing.check_health()
    }

    /// Whether work accepted earlier may still finish. An unsettled
    /// column-family change refuses new work only.
    fn check_accepted_work_authority(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        if let Some(owner) = self.state.wal.cloud_owner() {
            owner.check(&self.state.fs, self.state.writer_epoch)?;
        }
        if self.state.manifest.is_selected() {
            self.state.ensure_metadata_current()?;
        }
        if self.state.partial_apply_prefix || self.pipeline.memtable_apply.terminal_prefix() {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "a memtable group has an unknown applied prefix; restart before admitting writes"
                    .into(),
            ));
        }
        self.authority.fencing.check_lease()
    }

    fn ddl_requires_restart(&self) -> bool {
        self.authority.fencing.ddl_authority_ambiguous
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
        if let Some(owner) = self.state.wal.cloud_owner() {
            owner.check(&self.state.fs, self.state.writer_epoch)?;
        }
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
        cache.publish_from_state(&self.state, cf_id, self.authority.read_diagnostics.as_ref());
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
        let budget = self.routing.runtime_response_timeout;
        if let Some(confirm) = self.routing.router.confirm_after(&resp, budget) {
            // Applied, so settled; the caller hears once it is confirmed.
            self.push_confirmation(confirm);
            self.finish_commit(request_id);
            return;
        }
        self.confirmations.answered(request_id);
        self.routing.respond(request_id, resp);
        cntryl_midge_core::failpoints::fail_point!("midge::runtime::after_response");
        self.finish_commit(request_id);

        // Optional trace
        if self.diagnostics.trace_enabled {
            tracing::trace!(request_id, "response routed");
        }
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
