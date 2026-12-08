//! Incremental WAL replay through the engine's durable flush protocol.

use super::RuntimeStorageMaterialization;
use crate::runtime::actors::flush::{
    FlushActor, FlushBuildOutput, FlushIdentity, FlushMirrorTask, FlushPublicationDelta,
    FlushPublishTask, FlushWorkerResult,
};
use crate::runtime::state::FlushManifestPublication;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::ReadFs;
use cntryl_midge_core::types::CloudWalRecoveryMemorySnapshot;
use cntryl_midge_durability::metadata::accounting::Origin;
use cntryl_midge_durability::wal::recovery::streaming::{
    replay_wal_with_options, ReplayCheckpoint, ReplayCheckpointKind, ReplayOptions, ReplayScratch,
    StreamingReplayLimits,
};
use cntryl_midge_table::memtable::SkipListMemtable;
use std::collections::HashMap;
use std::sync::Arc;

mod names;
#[cfg(test)]
mod tests;

pub(super) struct StartupWalReplay {
    pub fs: Arc<dyn ReadFs>,
    /// The planned WAL files in `fs`, in replay order.
    pub segments: cntryl_midge_durability::wal::recovery::ReplaySegments,
    pub limits: StreamingReplayLimits,
    /// Sequences at or below this belong to WAL salvage set aside unreplayed.
    pub sequence_floor: u64,
    pub scope: Option<cntryl_midge_core::common::DeadlineScope>,
    pub substituted_wal: Option<SubstitutedWal>,
    pub local: Option<LocalReplay>,
    pub memory: Option<CloudRecoveryMemory>,
}

pub(super) struct CloudRecoveryMemory {
    budget: ResourceBudget,
    read_window: usize,
    checkpoint_workspace: ResourceBudget,
    maintenance_workspace: ResourceBudget,
    checkpoint_tail: bool,
}

impl CloudRecoveryMemory {
    pub(super) fn new(opts: &crate::OpenOptions, limits: StreamingReplayLimits) -> Self {
        let allowance = opts.memory_budget_bytes_for_wal_recovery();
        let checkpoint_tail = opts.has_explicit_cloud_wal_recovery_memory();
        let checkpoint_workspace = if checkpoint_tail {
            allowance / 4
        } else {
            opts.flush_memory_limit().min(allowance)
        };
        let budget = opts.phase_memory_pool(allowance);
        let checkpoint_workspace = budget.child(checkpoint_workspace);
        // Keep the default metadata and WAL catalog allowances on their
        // original limits while accounting both in the startup ledger.
        let maintenance_workspace = if checkpoint_tail {
            checkpoint_workspace.clone()
        } else {
            budget.child(opts.compaction_memory_pool_size())
        };
        Self {
            checkpoint_workspace,
            maintenance_workspace,
            budget,
            read_window: StartupWalReplay::read_window(opts, limits),
            checkpoint_tail,
        }
    }

    pub(super) fn reserve_decode_window(
        &self,
        limits: StreamingReplayLimits,
        probing_local_wal: bool,
    ) -> MidgeResult<ResourceReservation> {
        // A spanning read can retain the first window, the current window
        // and its replacement, as well as the assembled encoded frame.
        // Salvage can open a second reader while the first is still alive.
        // Unwrapped local probes also use a separate frame read-ahead window.
        let read_ahead = if probing_local_wal {
            limits.max_frame_bytes.min(1024 * 1024)
        } else {
            0
        };
        let windows = self
            .read_window
            .saturating_mul(4)
            .max(read_ahead.saturating_mul(3));
        let bytes = windows
            .saturating_add(limits.max_frame_bytes)
            .saturating_add(limits.max_pending_txn_bytes);
        self.budget
            .reserve(bytes, "cloud WAL read and decode workspace")
    }

    pub(super) fn checkpoint_pool(&self) -> ResourceBudget {
        self.checkpoint_workspace.clone()
    }

    pub(super) fn maintenance_pool(&self) -> ResourceBudget {
        self.maintenance_workspace.clone()
    }

    fn snapshot(&self, limits: StreamingReplayLimits) -> CloudWalRecoveryMemorySnapshot {
        CloudWalRecoveryMemorySnapshot {
            allowance_bytes: self.budget.limit(),
            read_window_bytes: self.read_window,
            max_frame_bytes: limits.max_frame_bytes,
            max_pending_transaction_bytes: limits.max_pending_txn_bytes,
            pending_transaction_buffer_bytes: limits
                .max_pending_txn_bytes
                .min(limits.max_memtable_encoded_bytes / 2),
            max_memtable_encoded_bytes: limits.max_memtable_encoded_bytes,
            target_memtable_encoded_bytes: limits.target_memtable_encoded_bytes,
            checkpoint_workspace_bytes: self.checkpoint_workspace.limit(),
            peak_accounted_bytes: self.budget.peak(),
        }
    }
}

pub(super) struct LocalReplay {
    fs: Arc<dyn cntryl_midge_core::io::Fs>,
    fence: crate::runtime::wal_history::WalHistoryFence,
    scratch_limit: u64,
}

/// A damaged catalog suffix replayed through verified local members. Its
/// original immutable keys must never be uploaded again.
pub(super) struct SubstitutedWal {
    entries: Vec<cntryl_midge_durability::wal::cloud_catalog::CatalogEntry>,
    anchor: cntryl_midge_durability::wal::format::ChainLink,
}

impl SubstitutedWal {
    pub(super) fn from_plan(
        plan: &cntryl_midge_durability::wal::planner::RecoveryPlan,
        catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    ) -> Option<Self> {
        let first = plan
            .local_segments
            .keys()
            .filter(|id| plan.retire_catalog_from.is_none_or(|from| **id < from))
            .find_map(|id| catalog.entries().iter().position(|entry| entry.id() == *id))?;
        let end = catalog
            .entries()
            .iter()
            .position(|entry| plan.retire_catalog_from == Some(entry.id()))
            .unwrap_or(catalog.entries().len());
        if first >= end {
            return None;
        }
        Some(Self {
            entries: catalog.entries()[first..end].to_vec(),
            anchor: catalog.entries()[first].prev(),
        })
    }
}

impl StartupWalReplay {
    pub(super) fn local(
        opts: &super::super::OpenOptions,
        state: &crate::runtime::RuntimeState,
        fence: crate::runtime::wal_history::WalHistoryFence,
    ) -> Self {
        use cntryl_midge_durability::wal::{recovery::ReplaySegments, segment_file_name, WAL_DIR};

        let fs = cntryl_midge_core::io::subdirectory(Arc::clone(&state.fs), WAL_DIR);
        let segments = ReplaySegments::from_ledger(state.wal.history.ledger(), |id| {
            cntryl_midge_core::io::FsPath::new(segment_file_name(id))
        });
        Self {
            fs: fs.clone(),
            segments,
            limits: Self::limits(opts),
            sequence_floor: 0,
            scope: state.startup_scope.clone(),
            substituted_wal: None,
            local: Some(LocalReplay {
                fs,
                fence,
                scratch_limit: opts.local_storage_budget_bytes(),
            }),
            memory: None,
        }
    }

    pub(super) fn read_window(
        opts: &super::super::OpenOptions,
        limits: StreamingReplayLimits,
    ) -> usize {
        (opts.memory_budget_bytes_for_wal_recovery() / 64)
            .min(limits.max_frame_bytes)
            .max(1)
    }

    pub(super) fn limits(opts: &super::super::OpenOptions) -> StreamingReplayLimits {
        let disk_window =
            usize::try_from(opts.local_storage_budget_bytes() / 2).unwrap_or(usize::MAX);
        let memory = opts.memory_budget_bytes_for_wal_recovery();
        let hard_limit = (memory / 8).min(disk_window);
        let target_memory = if opts.has_explicit_cloud_wal_recovery_memory() {
            memory / 16
        } else {
            opts.memtable_size_limit()
        };
        let target = target_memory
            .saturating_add(cntryl_midge_table::memtable::size_bound::FIXED_SST_BYTES)
            .min(hard_limit);
        StreamingReplayLimits {
            max_frame_bytes: (memory / 4)
                .min(cntryl_midge_durability::wal::frame::WAL_MAX_RECORD_LEN),
            max_pending_txn_bytes: (memory / 4)
                .min(cntryl_midge_durability::wal::frame::WAL_MAX_VALUE_LEN)
                .saturating_add(4096),
            max_memtable_encoded_bytes: hard_limit,
            target_memtable_encoded_bytes: target,
        }
    }

    pub(super) fn writer_max_txn_bytes(opts: &super::super::OpenOptions) -> usize {
        let disk_window =
            usize::try_from(opts.local_storage_budget_bytes() / 2).unwrap_or(usize::MAX);
        (opts.memory_budget_bytes() / 16).min(disk_window)
    }

    pub(super) fn replay(
        mut self,
        materialized: &mut RuntimeStorageMaterialization,
    ) -> MidgeResult<Option<CloudWalRecoveryMemorySnapshot>> {
        self.admit_checkpoint_window(materialized)?;
        let _decode_memory = self
            .memory
            .as_ref()
            .filter(|_| !self.segments.is_empty())
            .map(|memory| memory.reserve_decode_window(self.limits, false))
            .transpose()?;
        let mut writer =
            ReplayCheckpointWriter::new(materialized, self.limits, self.memory.as_ref())?;
        let mut memtables = HashMap::new();
        let replay = self.replay_segments(materialized, &mut writer, &mut memtables);
        // Accepted worker work stays owned while the startup worker holds its lease.
        let recovery = replay.and_then(|stats| {
            self.settle_recovery(materialized, &mut writer, &mut memtables, &stats)?;
            Ok(stats)
        });
        #[cfg(any(test, feature = "failpoints"))]
        super::test_control::actor_join_started();
        let shutdown = writer.actor.shutdown_and_join();
        let stats = recovery?;
        shutdown?;
        if self.memory.is_some() {
            for table in memtables.values() {
                table.release_memory_after_replay();
            }
        }
        self.install_recovered_tables(materialized, &stats, memtables)?;
        Ok(self
            .memory
            .as_ref()
            .map(|memory| memory.snapshot(self.limits)))
    }

    fn admit_checkpoint_window(
        &mut self,
        materialized: &RuntimeStorageMaterialization,
    ) -> MidgeResult<()> {
        if let Some(storage) = &materialized.runtime_config.hybrid_storage {
            self.limits.max_memtable_encoded_bytes = self.limits.max_memtable_encoded_bytes.min(
                usize::try_from(storage.budget_snapshot().free_bytes / 2).unwrap_or(usize::MAX),
            );
            self.limits.target_memtable_encoded_bytes = self
                .limits
                .target_memtable_encoded_bytes
                .min(self.limits.max_memtable_encoded_bytes);
            let minimum = if self
                .memory
                .as_ref()
                .is_some_and(|memory| memory.checkpoint_tail)
            {
                cntryl_midge_table::memtable::size_bound::FIXED_SST_BYTES + 1
            } else {
                1
            };
            if self.limits.max_memtable_encoded_bytes < minimum {
                return Err(MidgeError::NoSpace(
                    "local residue leaves no WAL recovery checkpoint capacity".into(),
                ));
            }
        }
        Ok(())
    }

    fn replay_segments(
        &self,
        materialized: &mut RuntimeStorageMaterialization,
        writer: &mut ReplayCheckpointWriter,
        memtables: &mut HashMap<u32, Arc<SkipListMemtable>>,
    ) -> MidgeResult<cntryl_midge_durability::wal::recovery::RecoveryStats> {
        let policy = match materialized.state.recovery_policy() {
            cntryl_midge_durability::RecoveryPolicy::Strict => {
                cntryl_midge_durability::wal::recovery::ReplayPolicy::Strict
            }
            cntryl_midge_durability::RecoveryPolicy::Salvage => {
                cntryl_midge_durability::wal::recovery::ReplayPolicy::SalvageValidPrefix
            }
        };
        let frontiers = materialized.state.manifest.flush_frontiers().clone();
        let scope = self
            .scope
            .clone()
            .or_else(|| materialized.state.startup_scope.clone());
        let storage = materialized.runtime_config.hybrid_storage.clone();
        let scratch_directory = materialized
            .state
            .fs
            .host_addressing()
            .map_or_else(std::env::temp_dir, |addressing| {
                addressing.root.to_path_buf()
            });
        let local_reserved = std::cell::Cell::new(0_u64);
        let local_limit = self.local.as_ref().map_or(0, |local| local.scratch_limit);
        let admit = |bytes| {
            if let Some(storage) = &storage {
                storage.admit_local_scratch_bytes(bytes)
            } else {
                let next = local_reserved
                    .get()
                    .checked_add(bytes)
                    .filter(|next| *next <= local_limit)
                    .ok_or_else(|| {
                        MidgeError::NoSpace(
                            "local WAL recovery scratch exceeds its disk budget".into(),
                        )
                    })?;
                local_reserved.set(next);
                Ok(())
            }
        };
        let release = |bytes| match storage.as_ref() {
            Some(storage) => storage.release_local_scratch_bytes(bytes),
            None => local_reserved.set(local_reserved.get() - bytes),
        };
        let scratch = ReplayScratch {
            directory: &scratch_directory,
            admit: &admit,
            release: &release,
        };
        replay_wal_with_options(
            self.fs.as_ref(),
            &self.segments,
            memtables,
            policy,
            self.limits,
            ReplayOptions {
                scope: scope.as_ref(),
                scratch: Some(scratch),
                memory: self.memory.as_ref().map(|memory| &memory.budget),
                salvage_record_errors: self.local.is_some(),
                ..ReplayOptions::new(
                    cntryl_midge_durability::wal::replay::ReplaySelection::Frontiers(&frontiers),
                )
            },
            &mut |tables, boundary| writer.checkpoint(materialized, tables, boundary),
        )
    }

    fn settle_recovery(
        &mut self,
        materialized: &mut RuntimeStorageMaterialization,
        writer: &mut ReplayCheckpointWriter,
        memtables: &mut HashMap<u32, Arc<SkipListMemtable>>,
        stats: &cntryl_midge_durability::wal::recovery::RecoveryStats,
    ) -> MidgeResult<()> {
        if let Some(local) = &self.local {
            self.sequence_floor = crate::runtime::RuntimeState::settle_local_wal_outcome(
                local.fs.as_ref(),
                &mut materialized.state.wal.history,
                Some(&local.fence),
                stats,
            )?;
            return Ok(());
        }
        // Cloud planning preserves a sequence floor for the history it sets
        // aside. A break only replay sees has no such proof (#821).
        if let Some(stop) = &stats.salvage_stop {
            return Err(MidgeError::RecoveryFailed(format!(
                "cloud WAL replay stopped at segment {} after planning; salvage cannot set it aside",
                stop.segment
            )));
        }
        if self.substituted_wal.is_some()
            || self
                .memory
                .as_ref()
                .is_some_and(|memory| memory.checkpoint_tail)
        {
            let boundary = stats.max_sequence.unwrap_or(0).max(self.sequence_floor);
            writer.checkpoint(
                materialized,
                memtables,
                ReplayCheckpoint {
                    through_sequence: boundary,
                    kind: ReplayCheckpointKind::Prefix,
                },
            )?;
            if let Some(substitute) = &self.substituted_wal {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::startup::substituted_wal_after_checkpoint_before_catalog_retire"
                );
                substitute.retire_after_checkpoint(materialized, boundary)?;
            }
        }
        Ok(())
    }

    fn install_recovered_tables(
        &self,
        materialized: &mut RuntimeStorageMaterialization,
        stats: &cntryl_midge_durability::wal::recovery::RecoveryStats,
        memtables: HashMap<u32, Arc<SkipListMemtable>>,
    ) -> MidgeResult<()> {
        materialized
            .state
            .check_startup_scope("cloud WAL replay installation")?;
        let runtime = &mut materialized.state;
        runtime.raise_sequence_to(stats.max_sequence.unwrap_or(0).max(self.sequence_floor));
        runtime.wal.frontiers.advance_local_to(runtime.sequence);
        runtime.compaction_output_generation = runtime
            .compaction_output_generation
            .max(runtime.sequence)
            .max(
                runtime
                    .manifest
                    .next_sst_seqs
                    .values()
                    .copied()
                    .max()
                    .unwrap_or(0),
            );
        let recovery_stats = &mut runtime.recovery_stats;
        recovery_stats.wal_recovery_records_replayed = stats.record_count;
        recovery_stats.wal_recovery_bytes_replayed = stats.bytes;
        runtime.record_recovery_metrics();
        if stats.had_corruption {
            runtime.mark_opened_in_salvage_mode();
            runtime.mark_persistence_anomaly();
        }
        for (cf_id, memtable) in memtables {
            if let Some(cf) = runtime.column_families.get_mut(&cf_id) {
                cf.memtable = memtable;
            }
        }
        runtime.total_memtable_bytes = runtime
            .column_families
            .values()
            .map(|cf| cf.memtable.size_bytes())
            .sum();
        runtime.reinitialize_active_memtable_segment_tracking();
        // Replay installs only complete WAL units, after every checkpoint and
        // final memtable has succeeded. Snapshot visibility must follow that
        // installed cut; allocation alone never publishes it on an error path.
        runtime.applied_sequence = runtime.sequence;
        Ok(())
    }
}

struct ReplayCheckpointWriter {
    actor: FlushActor,
    rx: crossbeam::channel::Receiver<FlushWorkerResult>,
    names: names::Names,
    parts: Vec<CheckpointPart>,
}

struct CheckpointPart {
    file: cntryl_midge_durability::metadata::FileMeta,
    memory: cntryl_midge_core::common::resource_budget::ResourceReservation,
}

impl ReplayCheckpointWriter {
    fn new(
        materialized: &RuntimeStorageMaterialization,
        limits: StreamingReplayLimits,
        memory: Option<&CloudRecoveryMemory>,
    ) -> MidgeResult<Self> {
        let (tx, rx) = crossbeam::channel::bounded(1);
        let worker_budget = memory.map_or_else(
            || ResourceBudget::new(materialized.runtime_config.flush_memory_limit),
            CloudRecoveryMemory::checkpoint_pool,
        );
        let actor = FlushActor::new_with_worker_count(
            &materialized.state.fs,
            false,
            &materialized.runtime_config.compression_policy,
            &tx,
            &worker_budget,
            None,
            1,
        )?;
        Ok(Self {
            actor,
            rx,
            names: names::Names::new(limits),
            parts: Vec::new(),
        })
    }

    fn checkpoint(
        &mut self,
        materialized: &mut RuntimeStorageMaterialization,
        tables: &mut HashMap<u32, Arc<SkipListMemtable>>,
        boundary: ReplayCheckpoint,
    ) -> MidgeResult<()> {
        let sequence = boundary.through_sequence;
        match boundary.kind {
            ReplayCheckpointKind::Prefix => checkpoint(
                materialized,
                &mut self.actor,
                &self.rx,
                tables,
                &mut self.names,
                sequence,
            ),
            ReplayCheckpointKind::Stage { cf_id } => stage_checkpoint_part(
                materialized,
                &mut self.actor,
                &self.rx,
                tables,
                &mut self.names,
                cf_id,
                sequence,
                &mut self.parts,
            ),
            ReplayCheckpointKind::Publish { cf_id } => publish_checkpoint_parts(
                materialized,
                cf_id,
                sequence,
                std::mem::take(&mut self.parts),
            ),
        }
    }
}

impl SubstitutedWal {
    /// Publish recovered rows and frontiers first; only then withdraw the
    /// damaged suffix in a fenced CAS and replace local history. A crash at
    /// any boundary retains either the original local WAL or authoritative SSTs.
    fn retire_after_checkpoint(
        &self,
        materialized: &mut RuntimeStorageMaterialization,
        floor: u64,
    ) -> MidgeResult<()> {
        let config = &materialized.runtime_config;
        let storage = config
            .hybrid_storage
            .as_ref()
            .ok_or_else(|| MidgeError::Internal("substituted WAL without cloud storage".into()))?;
        let scope = materialized.state.startup_scope.clone().unwrap_or_else(|| {
            cntryl_midge_core::common::DeadlineScope::new(
                cntryl_midge_core::common::OperationDeadline::unbounded(),
            )
        });
        let first = self
            .entries
            .first()
            .expect("substituted suffix is nonempty")
            .id();
        crate::runtime::hybrid_persistence::CloudPersistence::new(Arc::clone(storage))
            .set_aside_catalog_suffix_with_authority_within(
                config.writer_epoch,
                Some(first),
                &self.entries,
                floor,
                &|| validate_lease(config),
                &scope.deadline(),
            )?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::startup::substituted_wal_after_catalog_retire_before_local_rebase"
        );
        scope.check("substituted WAL local history")?;
        let history = &mut materialized.state.wal.history;
        let floor = floor.max(history.ledger().seq_reserved_through());
        if floor > history.ledger().seq_reserved_through() {
            history.reserve(floor)?;
        }
        history.rebase(self.anchor, history.ledger().next_segment_id())?;
        let config = &mut materialized.runtime_config;
        config
            .recovered_cloud_wal_entries
            .retain(|id, _| *id < first);
        config
            .recovered_cloud_wal_segments
            .retain(|id, _| *id < first);
        config
            .recovered_cloud_wal_segment_epochs
            .retain(|id, _| *id < first);
        config.recovered_local_wal_segments.clear();
        config.recovered_local_wal_segment_epochs.clear();
        Ok(())
    }
}

fn checkpoint(
    materialized: &mut RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    tables: &mut HashMap<u32, Arc<SkipListMemtable>>,
    names: &mut names::Names,
    through_sequence: u64,
) -> MidgeResult<()> {
    let mut families: Vec<_> = tables.keys().copied().collect();
    families.sort_unstable();
    for cf_id in families {
        materialized
            .state
            .check_startup_scope("recovery checkpoint family")?;
        let table = Arc::clone(&tables[&cf_id]);
        if table.size_bytes() == 0 {
            tables.remove(&cf_id);
            continue;
        }
        super::timing::measure("recovery_checkpoint", || {
            checkpoint_family(
                materialized,
                actor,
                rx,
                cf_id,
                table,
                names,
                through_sequence,
            )
        })?;
        // Release replay memory only after the existing publication protocol
        // has made the new SST authoritative. Remote WAL remains retained.
        tables.remove(&cf_id);
    }
    Ok(())
}

fn checkpoint_family(
    materialized: &mut RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    cf_id: u32,
    table: Arc<SkipListMemtable>,
    names: &mut names::Names,
    through_sequence: u64,
) -> MidgeResult<()> {
    let (build, sst_seq) = build_checkpoint_output(
        materialized,
        actor,
        rx,
        cf_id,
        table,
        names,
        through_sequence,
    )?;
    let state = &materialized.state;
    let accounting = state.metadata_accounting().clone();
    let medium = state.metadata_medium();
    let started = std::time::Instant::now();
    let result = publish_checkpoint_output(materialized, actor, rx, build, sst_seq);
    accounting.publication_attempt(Origin::Recovery, medium, started.elapsed(), result.is_err());
    if let Ok(bytes) = &result {
        accounting.flush_committed(Origin::Recovery, medium, *bytes, started.elapsed());
    } else if actor.is_inflight() {
        // A timed receive can return while accepted work remains owned.
        // Do not claim this prefix is a complete publication observation.
        accounting.invalidate_missing_publication_start();
    }
    result?;
    cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_checkpoint");
    Ok(())
}

fn build_checkpoint_output(
    materialized: &mut RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    cf_id: u32,
    table: Arc<SkipListMemtable>,
    names: &mut names::Names,
    through_sequence: u64,
) -> MidgeResult<(FlushBuildOutput, u64)> {
    materialized
        .state
        .check_startup_scope("recovery checkpoint acceptance")?;
    let sst_seq = super::timing::measure("recovery_checkpoint_reservation", || {
        names.take(cf_id, |count| {
            reserve_sst_sequence(materialized, cf_id, count)
        })
    })?;
    let state = &mut materialized.state;
    let config = &materialized.runtime_config;
    let identity = FlushIdentity {
        flush_id: state.next_flush_id,
        writer_epoch: config.writer_epoch,
        cf_id,
        sequence: through_sequence,
    };
    state.next_flush_id = state.next_flush_id.checked_add(1).ok_or_else(|| {
        MidgeError::ResourceLimit("flush identity space exhausted during recovery".into())
    })?;
    let staging_path = std::path::Path::new(cntryl_midge_table::sst::fs::FLUSH_STAGING_DIR).join(
        format!("recovery-{}-{}.tmp", config.writer_epoch, identity.flush_id),
    );
    let completion = super::timing::measure("recovery_checkpoint_construction", || {
        actor.submit_build(
            identity,
            table,
            staging_path,
            config.hybrid_storage.as_ref(),
        )?;
        let FlushWorkerResult::Build(completion) = receive_completion(
            actor,
            rx,
            state.startup_scope.as_ref(),
            "recovery flush build",
        )?
        else {
            return Err(MidgeError::Internal(
                "unexpected recovery publication completion".into(),
            ));
        };
        Ok(completion)
    })?;
    let file_meta = completion.result?;
    Ok((
        FlushBuildOutput {
            identity,
            staging_path: completion.staging_path,
            file_meta,
            reservation: completion.reservation,
        },
        sst_seq,
    ))
}

fn publish_checkpoint_output(
    materialized: &mut RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    build: FlushBuildOutput,
    sst_seq: u64,
) -> MidgeResult<u64> {
    let (delta, reservation) = upload_checkpoint_output(materialized, actor, rx, build, sst_seq)?;
    let cloud_metadata_published = commit_and_mirror_checkpoint(
        &mut materialized.state,
        &materialized.runtime_config,
        actor,
        rx,
        &delta,
        reservation,
    )?;
    super::timing::measure("recovery_checkpoint_installation", || {
        install_checkpoint_output(materialized, &delta, reservation, cloud_metadata_published)
    })?;
    Ok(delta.file_meta.size_bytes)
}

fn upload_checkpoint_output(
    materialized: &RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    build: FlushBuildOutput,
    sst_seq: u64,
) -> MidgeResult<(
    FlushPublicationDelta,
    Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
)> {
    let state = &materialized.state;
    let config = &materialized.runtime_config;
    let identity = build.identity;
    let name = cntryl_midge_core::cloud_layout::file_name(identity.cf_id, 0, sst_seq);
    let completion = super::timing::measure("recovery_checkpoint_publication", || {
        actor.submit_publish(FlushPublishTask {
            build,
            sst_name: name.clone(),
            sst_seq,
            fs: Arc::clone(&state.fs),
            storage: Arc::new(crate::runtime::actors::flush::HybridFlushStorage::new(
                config.hybrid_storage.clone(),
                config.cloud_metadata_storage.clone(),
            )),
            lease_validity: config.lease_validity.clone(),
            lease_healthy: config.lease_healthy.clone(),
            leader_store: config.leader_store.clone(),
            leader_holder_id: config.leader_holder_id.clone(),
        })?;
        #[cfg(any(test, feature = "failpoints"))]
        super::test_control::before_publish_receive();
        let FlushWorkerResult::Publish(completion) = receive_completion(
            actor,
            rx,
            state.startup_scope.as_ref(),
            "recovery flush publish",
        )?
        else {
            return Err(MidgeError::Internal(
                "unexpected recovery build completion".into(),
            ));
        };
        Ok(completion)
    })?;
    let delta = completion.result?;
    actor.finish_pipeline(completion.identity.flush_id);
    Ok((delta, completion.reservation))
}

#[allow(clippy::too_many_arguments)] // A staged part has no authority outside its recovery checkpoint.
fn stage_checkpoint_part(
    materialized: &mut RuntimeStorageMaterialization,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    tables: &mut HashMap<u32, Arc<SkipListMemtable>>,
    names: &mut names::Names,
    cf_id: u32,
    through_sequence: u64,
    parts: &mut Vec<CheckpointPart>,
) -> MidgeResult<()> {
    let table = tables.remove(&cf_id).ok_or_else(|| {
        MidgeError::Internal("recovery checkpoint partition has no memtable".into())
    })?;
    let (build, sst_seq) = build_checkpoint_output(
        materialized,
        actor,
        rx,
        cf_id,
        table,
        names,
        through_sequence,
    )?;
    let (delta, reservation) = upload_checkpoint_output(materialized, actor, rx, build, sst_seq)?;
    // The object receipt is already pinned by upload. Local working space can
    // be released while the retained WAL remains authoritative.
    let remote = materialized.runtime_config.hybrid_storage.is_some();
    install_checkpoint_output(materialized, &delta, reservation, remote)?;
    let metadata = &delta.file_meta;
    let bytes = metadata
        .name
        .len()
        .saturating_add(metadata.smallest_key.as_ref().map_or(0, Vec::len))
        .saturating_add(metadata.largest_key.as_ref().map_or(0, Vec::len))
        .saturating_add(size_of::<CheckpointPart>())
        .saturating_mul(4);
    let memory = materialized
        .runtime_config
        .metadata_publication_lock
        .capture_memory()
        .reserve(bytes, "staged WAL recovery SST metadata")?;
    parts.push(CheckpointPart {
        file: metadata.into(),
        memory,
    });
    cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_staging_checkpoint_part");
    Ok(())
}

fn publish_checkpoint_parts(
    materialized: &mut RuntimeStorageMaterialization,
    cf_id: u32,
    through_sequence: u64,
    parts: Vec<CheckpointPart>,
) -> MidgeResult<()> {
    materialized
        .state
        .check_startup_scope("recovery checkpoint group commit")?;
    validate_lease(&materialized.runtime_config)?;
    let (files, held): (Vec<_>, Vec<_>) = parts
        .into_iter()
        .map(|part| (part.file, part.memory))
        .unzip();
    materialized
        .state
        .commit_recovery_checkpoint_parts(cf_id, through_sequence, files)?;
    mirror_checkpoint_manifest(materialized)?;
    drop(held);
    cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_checkpoint");
    Ok(())
}

fn commit_and_mirror_checkpoint(
    state: &mut crate::runtime::state::RuntimeState,
    config: &crate::runtime::RuntimeConfig,
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    delta: &FlushPublicationDelta,
    reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
) -> MidgeResult<bool> {
    state.check_startup_scope("recovery checkpoint commit")?;
    validate_lease(config)?;
    state.record_flush_publication_intent(
        delta.identity.cf_id,
        delta.identity.sequence,
        &delta.file_meta,
    )?;
    state.check_startup_scope("recovery checkpoint manifest publication")?;
    validate_monotonic_lease(config)?;
    state.commit_flush_publication_for(FlushManifestPublication {
        origin: Origin::Recovery,
        cf_id: delta.identity.cf_id,
        sequence: delta.identity.sequence,
        file_meta: &delta.file_meta,
        next_sst_seq: delta.next_sst_seq,
        require_snapshot: config.hybrid_storage.is_some(),
    })?;
    actor.submit_mirror(FlushMirrorTask {
        phase: crate::runtime::actors::flush::FlushMirrorPhase::IntentCleared,
        delta: delta.clone(),
        reservation,
        fs: Arc::clone(&state.fs),
        metadata_cut: None,
        storage: Arc::new(crate::runtime::actors::flush::HybridFlushStorage::new(
            config.hybrid_storage.clone(),
            config.cloud_metadata_storage.clone(),
        )),
        metadata_publication_lock: config.metadata_publication_lock.clone(),
        lease_validity: config.lease_validity.clone(),
        lease_healthy: config.lease_healthy.clone(),
        leader_store: config.leader_store.clone(),
        leader_holder_id: config.leader_holder_id.clone(),
        deadline: state.startup_scope.as_ref().map_or_else(
            || {
                cntryl_midge_core::common::OperationDeadline::from_budget(
                    config.runtime_response_timeout,
                )
            },
            cntryl_midge_core::common::DeadlineScope::deadline,
        ),
    })?;
    let FlushWorkerResult::Mirror(mirror) = receive_completion(
        actor,
        rx,
        state.startup_scope.as_ref(),
        "recovery flush mirror",
    )?
    else {
        return Err(MidgeError::Internal(
            "unexpected recovery mirror completion".into(),
        ));
    };
    let cloud_metadata_published = mirror.result?;
    actor.finish_pipeline(mirror.delta.identity.flush_id);
    Ok(cloud_metadata_published)
}

fn reserve_sst_sequence(
    materialized: &mut RuntimeStorageMaterialization,
    cf_id: u32,
    count: u64,
) -> MidgeResult<std::ops::Range<u64>> {
    materialized
        .state
        .check_startup_scope("recovery SST name reservation")?;
    validate_lease(&materialized.runtime_config)?;
    let state = &mut materialized.state;
    let sst_seq = state
        .manifest
        .next_sst_seqs
        .get(&cf_id)
        .copied()
        .unwrap_or(1);
    let next_seq = sst_seq.checked_add(count).ok_or_else(|| {
        MidgeError::ResourceLimit("SST sequence space exhausted during recovery".into())
    })?;
    // Reserve the immutable object name durably before any upload. A restart
    // must never reuse an orphan's name for a different replay partition.
    state.manifest.set_next_sst_seq(cf_id, next_seq);
    cntryl_midge_core::failpoints::fail_point!("midge::recovery::before_name_reservation");
    let checkpoint = state
        .manifest_store
        .save_snapshot_for(Origin::Recovery, &state.manifest)?;
    state.manifest.adopt_checkpoint(checkpoint);
    mirror_checkpoint_manifest(materialized)?;
    cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_name_reservation");
    tracing::info!(target: "midge::recovery", phase = "name_reservation", reserved_names = count,
        "recovery SST names reserved durably");
    Ok(sst_seq..next_seq)
}

fn mirror_checkpoint_manifest(materialized: &RuntimeStorageMaterialization) -> MidgeResult<()> {
    let state = &materialized.state;
    let config = &materialized.runtime_config;
    if let Some(cloud) = &materialized.cloud_metadata_storage_for_mirror {
        validate_lease(config)?;
        super::CloudStartupRecovery::mirror_cloud_metadata_within(
            cloud,
            &state.fs,
            cntryl_midge_durability::RecoveryPolicy::Strict,
            crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                store: config.leader_store.as_deref().ok_or_else(|| {
                    MidgeError::Internal(
                        "cloud metadata publication requires a leader store".into(),
                    )
                })?,
                holder_id: config.leader_holder_id.as_deref().ok_or_else(|| {
                    MidgeError::Internal(
                        "cloud metadata publication requires a lease holder".into(),
                    )
                })?,
                writer_epoch: config.writer_epoch,
            },
            &config.metadata_publication_lock,
            |_| validate_lease(config),
            &state.startup_scope.clone().unwrap_or_else(|| {
                cntryl_midge_core::common::DeadlineScope::new(
                    cntryl_midge_core::common::OperationDeadline::unbounded(),
                )
            }),
        )?;
        validate_lease(config)?;
    }
    Ok(())
}

fn install_checkpoint_output(
    materialized: &mut RuntimeStorageMaterialization,
    delta: &crate::runtime::actors::flush::FlushPublicationDelta,
    reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
    cloud_metadata_published: bool,
) -> MidgeResult<()> {
    materialized
        .state
        .check_startup_scope("recovery checkpoint installation")?;
    let state = &mut materialized.state;
    let config = &materialized.runtime_config;
    let name = &delta.file_meta.name;
    if let Some(storage) = &config.hybrid_storage {
        if let Some(token) = reservation {
            storage.flush_completed_with_token(token, delta.file_meta.size_bytes);
        }
        if cloud_metadata_published {
            state
                .fs
                .remove_file(&cntryl_midge_core::io::FsPath::new(
                    cntryl_midge_core::cloud_layout::object_key(name),
                ))
                .map_err(cntryl_midge_core::io::FsError::into_midge)?;
            let (sst_bytes, wal_bytes) = local_storage_bytes(state)?;
            storage.reconcile_local_disk_usage(sst_bytes, wal_bytes);
        }
    }
    Ok(())
}

/// Local SST and WAL bytes below the database root.
pub(super) fn local_storage_bytes(state: &crate::runtime::RuntimeState) -> MidgeResult<(u64, u64)> {
    Ok((
        state.local_directory_bytes_within(cntryl_midge_table::sst::fs::SST_DIR)?,
        state.local_directory_bytes_within(cntryl_midge_durability::wal::WAL_DIR)?,
    ))
}

pub(super) fn validate_lease(config: &crate::runtime::RuntimeConfig) -> MidgeResult<()> {
    if let Some(scope) = &config.startup_scope {
        scope.check("recovery lease validation")?;
    }
    validate_monotonic_lease(config)?;
    if config
        .lease_healthy
        .as_ref()
        .is_some_and(|health| !health.load(std::sync::atomic::Ordering::Acquire))
    {
        return Err(MidgeError::Fenced(
            "lease lost during cloud WAL recovery".into(),
        ));
    }
    if let Some(store) = &config.leader_store {
        store
            .validate_epoch(
                config.leader_holder_id.as_deref().unwrap_or_default(),
                config.writer_epoch,
            )
            .map_err(|error| error.into_validation_error("cloud WAL recovery"))?;
    }
    if let Some(scope) = &config.startup_scope {
        scope.check("recovery lease validation completion")?;
    }
    validate_monotonic_lease(config)
}

fn validate_monotonic_lease(config: &crate::runtime::RuntimeConfig) -> MidgeResult<()> {
    if let Some(validity) = &config.lease_validity {
        validity.remaining(config.writer_epoch).map_err(|error| {
            error.into_validation_error("cloud WAL recovery monotonic lease validity")
        })?;
    }
    Ok(())
}

fn receive_completion(
    actor: &mut FlushActor,
    rx: &crossbeam::channel::Receiver<FlushWorkerResult>,
    scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    context: &str,
) -> MidgeResult<FlushWorkerResult> {
    if let Some(scope) = scope {
        scope.check(context)?;
    }
    let result = match scope.filter(|scope| scope.deadline().is_bounded()) {
        Some(scope) => rx
            .recv_timeout(scope.deadline().remaining())
            .map_err(|error| match error {
                crossbeam::channel::RecvTimeoutError::Timeout => {
                    MidgeError::Timeout(format!("{context} timed out"))
                }
                crossbeam::channel::RecvTimeoutError::Disconnected => {
                    MidgeError::Internal(format!("{context} disconnected"))
                }
            }),
        None => rx
            .recv()
            .map_err(|error| MidgeError::Internal(format!("{context}: {error}"))),
    };
    if let Some(scope) = scope {
        scope.check(context)?;
    }
    let completion = result?;
    if !actor.take_completion(&completion) {
        return Err(MidgeError::Fenced(format!(
            "{context} did not match its physical task owner"
        )));
    }
    Ok(completion)
}
