//! WAL, manifest, and intent-log recovery construction.

use super::{
    Arc, CloudState, ColumnFamilyState, CompactionState, Fs, HashMap, IntentLogEntry, Manifest,
    MidgeError, MidgeResult, PublicationPhase, RecoveryLoadState, RecoveryStatus,
    RuntimeDiagnostics, RuntimeMode, RuntimePersistence, RuntimeState, SkipListMemtable,
    SnapshotPinRegistry, SnapshotState, TransactionCoordination, WalRecoveryState, WalState,
    WritePressureState,
};
use cntryl_midge_core::common::DeadlineScope;
use cntryl_midge_core::io::FsError;
use cntryl_midge_durability::metadata::store::ManifestStore;

fn check_scope(scope: Option<&DeadlineScope>, context: &str) -> MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check(context))
}

impl RuntimeState {
    pub(crate) fn local_directory_bytes_within(&self, directory: &str) -> MidgeResult<u64> {
        use cntryl_midge_core::io::FsPath;

        self.check_startup_scope("startup storage accounting")?;
        let path = FsPath::new(directory);
        if !self.fs.exists(&path).map_err(FsError::into_midge)? {
            return Ok(0);
        }
        let mut total = 0_u64;
        for entry in self.fs.list_dir(&path).map_err(FsError::into_midge)? {
            self.check_startup_scope("startup storage accounting entry")?;
            let child = format!("{directory}/{}", entry.name);
            let bytes = if entry.is_dir {
                self.local_directory_bytes_within(&child)?
            } else {
                self.fs
                    .metadata(&FsPath::new(&child))
                    .map_err(FsError::into_midge)?
                    .len
            };
            total = total.checked_add(bytes).ok_or_else(|| {
                MidgeError::ResourceLimit("local storage accounting overflow".into())
            })?;
        }
        self.check_startup_scope("startup storage accounting completion")?;
        Ok(total)
    }
}

fn preserve_timeout(error: MidgeError, context: &str) -> MidgeError {
    match error {
        error @ MidgeError::Timeout(_) => error,
        error => MidgeError::RecoveryFailed(format!("{context}: {error}")),
    }
}

#[cfg(test)]
mod authority_tests;
#[cfg(test)]
mod timeout_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactionManifestState {
    Prepublication,
    Published,
    Partial,
}

/// The WAL history a recovery continues.
pub(crate) enum RecoveryWal {
    /// Open the local ledger under the lease of `writer_epoch`, an in-memory
    /// one in memory mode, and replay its members.
    Replay { writer_epoch: u64 },
    DeferredLocal {
        writer_epoch: u64,
        prepared: Option<(Manifest, Vec<IntentLogEntry>)>,
    },
    /// Cloud startup opened the ledger already; its WAL replays after the
    /// metadata loads.
    Deferred(crate::runtime::wal_history::WalHistory),
}

struct RecoveryWalInput {
    wal: RecoveryWal,
    fence: Option<crate::runtime::wal_history::WalHistoryFence>,
}

pub(super) struct RecoveredStartup {
    pub(super) opened_in_salvage_mode: bool,
    pub(super) manifest: Manifest,
    pub(super) intent_log: Vec<IntentLogEntry>,
    pub(super) wal: WalRecoveryState,
}

impl RuntimeState {
    /// The highest sequence the manifest proves was handed out: every SST's,
    /// and every live family's flush frontier. Replay skips each record at or
    /// below its family's frontier, so a new write must start above it. A
    /// frontier is a freeze sequence, which a WAL reservation can lift above
    /// every SST and WAL record; a host with a fresh cache never saw that
    /// reservation.
    pub(super) fn manifest_visible_sequence_floor(manifest: &Manifest) -> u64 {
        use cntryl_midge_durability::metadata::frontiers::FamilyFrontier;
        let file_sequences = manifest
            .files
            .iter()
            .filter_map(|file| file.largest_seq.or(file.smallest_seq));
        let frontiers =
            manifest
                .flush_frontiers()
                .iter()
                .filter_map(|(_, frontier)| match frontier {
                    FamilyFrontier::Live { through_sequence } => Some(through_sequence),
                    FamilyFrontier::Dropped => None,
                });
        file_sequences.chain(frontiers).max().unwrap_or(0)
    }

    pub(super) fn manifest_compaction_output_generation_floor(manifest: &Manifest) -> u64 {
        manifest
            .files
            .iter()
            .filter_map(|file| {
                cntryl_midge_core::cloud_layout::parse_compaction_file_name(&file.name)
            })
            .map(|(_, _, generation, _)| generation)
            // The manifest counter reserves names before cloud output
            // publication. An interrupted job can leave no visible SSTs.
            .chain(manifest.next_sst_seqs.values().copied())
            .max()
            .unwrap_or(0)
    }

    /// Create new runtime state with the given database path.
    /// If `memory_mode` is true, filesystem is never touched.
    #[cfg(test)]
    pub fn new(db_path: std::path::PathBuf, memory_mode: bool) -> Self {
        Self::try_new(
            db_path,
            memory_mode,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .expect("runtime state initialization failed")
    }

    /// [`Self::new`] for a writer under lease `writer_epoch`: a new WAL
    /// history starts in that epoch, so an event loop of the same epoch
    /// keeps its first segment.
    #[cfg(test)]
    pub(crate) fn new_in_epoch(
        db_path: &std::path::Path,
        memory_mode: bool,
        writer_epoch: u64,
    ) -> Self {
        let root = Self::test_root(db_path, memory_mode).expect("open the test root");
        Self::recover(
            db_path,
            memory_mode,
            root,
            cntryl_midge_durability::RecoveryPolicy::Strict,
            RecoveryWal::Replay { writer_epoch },
            None,
            None,
        )
        .expect("runtime state initialization failed")
    }

    /// Recover runtime state from a host directory, or from memory.
    #[cfg(any(test, all(feature = "internal-testing", feature = "cloud-common")))]
    pub fn try_new(
        db_path: impl AsRef<std::path::Path>,
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
    ) -> MidgeResult<Self> {
        let db_path = db_path.as_ref();
        let root = Self::test_root(db_path, memory_mode)?;
        Self::recover(
            db_path,
            memory_mode,
            root,
            recovery_policy,
            RecoveryWal::Replay { writer_epoch: 0 },
            None,
            None,
        )
    }

    #[cfg(any(test, all(feature = "internal-testing", feature = "cloud-common")))]
    fn test_root(db_path: &std::path::Path, memory_mode: bool) -> MidgeResult<Arc<dyn Fs>> {
        if memory_mode {
            return Ok(Arc::new(cntryl_midge_core::io::MockFs::new()));
        }
        Ok(Arc::new(
            cntryl_midge_core::io::RealFs::new(db_path).map_err(FsError::into_midge)?,
        ))
    }

    /// Recover runtime state from the database `root`.
    ///
    /// With [`RecoveryWal::Deferred`], only metadata is loaded: cloud startup
    /// replays its WAL afterwards, checkpointing incrementally once
    /// outstanding publication intents are repaired.
    ///
    /// # Errors
    ///
    /// Returns an error if recovery cannot create the database directories,
    /// validate the format marker, load the manifest or intent log, or replay
    /// WAL state.
    pub(crate) fn recover(
        db_path: &std::path::Path,
        memory_mode: bool,
        root: Arc<dyn Fs>,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        wal: RecoveryWal,
        wal_fence: Option<crate::runtime::wal_history::WalHistoryFence>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        check_scope(scope, "recovery filesystem")?;
        Self::ensure_directories(root.as_ref(), memory_mode)?;
        let format_version = if memory_mode {
            cntryl_midge_durability::metadata::format::CURRENT_FORMAT_VERSION
        } else {
            cntryl_midge_durability::metadata::ensure_or_create_format_marker(&root, db_path)?
        };
        check_scope(scope, "recovery directories")?;
        let fs = match scope {
            Some(scope) => cntryl_midge_core::io::scope_fs(root, scope.clone()),
            None => root,
        };
        let write_authority = wal_fence
            .as_ref()
            .map(crate::runtime::wal_history::WalHistoryFence::write_authority);
        let state = Self::initialize_recovery_core(
            db_path,
            memory_mode,
            recovery_policy,
            RecoveryWalInput {
                wal,
                fence: wal_fence,
            },
            fs,
            format_version,
            scope,
        )?;
        state.manifest_store.set_write_authority(write_authority);
        Ok(state)
    }

    fn initialize_recovery_core(
        db_path: &std::path::Path,
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        wal_input: RecoveryWalInput,
        fs: Arc<dyn Fs>,
        format_version: u32,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        let RecoveryWalInput { wal, fence } = wal_input;
        let persistence = RuntimePersistence::from_memory_mode(memory_mode);
        let startup = Self::load_startup_recovery(
            db_path,
            persistence,
            recovery_policy,
            wal,
            fence,
            &fs,
            scope,
        )?;
        Self::assemble_recovery(
            db_path,
            persistence,
            recovery_policy,
            startup,
            fs,
            format_version,
            scope,
        )
    }

    pub(super) fn assemble_recovery(
        db_path: &std::path::Path,
        persistence: RuntimePersistence,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        startup: RecoveredStartup,
        fs: Arc<dyn Fs>,
        format_version: u32,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        #[cfg(not(test))]
        let _ = db_path;
        let RecoveredStartup {
            opened_in_salvage_mode,
            manifest,
            intent_log,
            wal: wal_recovery,
        } = startup;
        let recovered_memtable_bytes = Self::recovered_memtable_bytes(&wal_recovery);
        let recovered_compaction_output_generation =
            Self::manifest_compaction_output_generation_floor(&manifest)
                .max(wal_recovery.recovered_sequence);
        let sst_names = super::SstNameAllocation::recovered(&manifest);
        let recovery_stats = super::RecoveryStats {
            wal_recovery_records_replayed: wal_recovery.records_replayed,
            wal_recovery_bytes_replayed: wal_recovery.bytes_replayed,
            ..Default::default()
        };

        let accounting = cntryl_midge_durability::metadata::accounting::Owner::new();
        let accounting_medium = if persistence.is_memory() {
            cntryl_midge_durability::metadata::accounting::Medium::MemoryOnly
        } else {
            cntryl_midge_durability::metadata::accounting::Medium::Persistent
        };
        let mut state = Self {
            #[cfg(test)]
            db_path: db_path.to_path_buf(),
            sequence: wal_recovery.recovered_sequence,
            applied_sequence: wal_recovery.recovered_sequence,
            partial_apply_prefix: false,
            compaction_output_generation: recovered_compaction_output_generation,
            transaction: TransactionCoordination {
                next_id: 0,
                pending_started_at: None,
            },
            column_families: wal_recovery.column_families,
            manifest: super::ManifestRuntimeState::new(manifest),
            fs: fs.clone(),
            startup_scope: scope.cloned(),
            manifest_store: Arc::new(ManifestStore::new_with_format(
                fs,
                accounting,
                accounting_medium,
                format_version,
            )),
            sst_names,
            recovery_sst_fs: None,
            salvaged_local_ssts: std::collections::HashSet::new(),
            ttl_clock: Arc::new(cntryl_midge_core::common::time::ObservedClock::default()),
            wal: WalState {
                frontiers: crate::runtime::frontiers::WalFrontiers::recovered_at(
                    wal_recovery.recovered_sequence,
                ),
                ..WalState::new(wal_recovery.history)
            },
            compaction: CompactionState::default(),
            cloud: CloudState::default(),
            snapshots: SnapshotState {
                max_snapshot_lifetime: std::time::Duration::from_hours(1), // 1 hour default
            },
            snapshot_pins: Arc::new(SnapshotPinRegistry::default()),
            diagnostics: Arc::new(RuntimeDiagnostics::default()),
            recent_delete_ranges: Vec::new(),
            limits: super::RuntimeLimits::for_persistence(persistence),
            mode: RuntimeMode {
                #[cfg(test)]
                read_only: false,
                persistence,
            },
            recovery: RecoveryStatus::new(
                recovery_policy,
                opened_in_salvage_mode || wal_recovery.opened_in_salvage_mode,
            ),
            intent_log,
            next_flush_id: 1,
            writer_epoch: 0,
            flush_metrics: super::FlushRuntimeMetrics::default(),
            write_pressure: WritePressureState::default(),
            total_memtable_bytes: recovered_memtable_bytes,
            retired_memtables: cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                usize::MAX,
            ),
            memory: None,
            memtable_admission_blocked: false,
            recovery_stats,
            active_compactions: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            pending_compaction_waits: std::collections::BTreeMap::new(),
        };
        Self::finish_recovery_state(&mut state, scope)?;
        Ok(state)
    }

    fn finish_recovery_state(state: &mut Self, scope: Option<&DeadlineScope>) -> MidgeResult<()> {
        check_scope(scope, "recovery state construction")?;
        state.record_recovery_metrics();
        state.reinitialize_active_memtable_segment_tracking();
        Ok(())
    }

    fn load_startup_recovery(
        db_path: &std::path::Path,
        persistence: RuntimePersistence,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        wal: RecoveryWal,
        wal_fence: Option<crate::runtime::wal_history::WalHistoryFence>,
        fs: &Arc<dyn Fs>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<RecoveredStartup> {
        let wal_dir = db_path.join("wal");
        let RecoveryLoadState {
            opened_in_salvage_mode,
            manifest,
            intent_log,
        } = if let RecoveryWal::DeferredLocal {
            prepared: Some((manifest, intents)),
            ..
        } = &wal
        {
            RecoveryLoadState {
                opened_in_salvage_mode: false,
                manifest: manifest.clone(),
                intent_log: intents.clone(),
            }
        } else {
            let load = || {
                Self::load_recovery_state(
                    db_path,
                    persistence.is_memory(),
                    recovery_policy,
                    fs,
                    scope,
                )
            };
            match &wal_fence {
                // Salvage rewrites the metadata files that it repairs.
                Some(fence)
                    if recovery_policy == cntryl_midge_durability::RecoveryPolicy::Salvage =>
                {
                    fence.with_writer_effect(load)?
                }
                _ => load()?,
            }
        };
        let column_families = Self::bootstrap_column_families(&manifest, persistence.is_memory());
        let wal_recovery = match wal {
            RecoveryWal::Replay { writer_epoch } => Self::recover_wal_state(
                persistence.is_memory(),
                fs,
                &wal_dir,
                recovery_policy,
                &manifest,
                column_families,
                (writer_epoch, scope, wal_fence),
            )?,
            RecoveryWal::Deferred(history) => {
                Self::empty_wal_recovery(&manifest, column_families, history)
            }
            RecoveryWal::DeferredLocal { writer_epoch, .. } => {
                let fence = wal_fence.ok_or_else(|| {
                    MidgeError::Internal("local replay requires the startup writer fence".into())
                })?;
                let wal = cntryl_midge_core::io::subdirectory(
                    Arc::clone(fs),
                    cntryl_midge_durability::wal::WAL_DIR,
                );
                let history = crate::runtime::wal_history::WalHistory::open_with_fence(
                    wal,
                    1,
                    writer_epoch,
                    &fence,
                )?;
                Self::empty_wal_recovery(&manifest, column_families, history)
            }
        };
        Ok(RecoveredStartup {
            opened_in_salvage_mode,
            manifest,
            intent_log,
            wal: wal_recovery,
        })
    }

    pub(crate) fn record_recovery_metrics(&self) {
        self.diagnostics.record(|metrics| {
            metrics.record_wal_recovery(
                self.recovery_stats.wal_recovery_records_replayed,
                self.recovery_stats.wal_recovery_bytes_replayed,
            );
        });
    }

    fn recovered_memtable_bytes(wal_recovery: &WalRecoveryState) -> usize {
        wal_recovery
            .column_families
            .values()
            .map(|cf| {
                cf.immutable_memtables
                    .iter()
                    .fold(cf.memtable.size_bytes(), |total, memtable| {
                        total.saturating_add(memtable.size_bytes())
                    })
            })
            .fold(0_usize, usize::saturating_add)
    }

    fn empty_wal_recovery(
        manifest: &Manifest,
        column_families: HashMap<u32, ColumnFamilyState>,
        history: crate::runtime::wal_history::WalHistory,
    ) -> WalRecoveryState {
        WalRecoveryState {
            column_families,
            recovered_sequence: Self::manifest_visible_sequence_floor(manifest),
            history,
            records_replayed: 0,
            bytes_replayed: 0,
            opened_in_salvage_mode: false,
        }
    }

    fn load_recovery_state(
        db_path: &std::path::Path,
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        fs: &Arc<dyn Fs>,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<RecoveryLoadState> {
        check_scope(scope, "recovery metadata")?;
        let mut opened_in_salvage_mode = false;
        let manifest = Self::load_manifest_within(
            db_path,
            memory_mode,
            recovery_policy,
            fs,
            &mut opened_in_salvage_mode,
            scope,
        )?;
        let intent_log = Self::load_intent_log(
            memory_mode,
            recovery_policy,
            fs,
            &mut opened_in_salvage_mode,
        )?;
        check_scope(scope, "recovery metadata")?;
        Ok(RecoveryLoadState {
            opened_in_salvage_mode,
            manifest,
            intent_log,
        })
    }

    #[cfg(test)]
    fn load_manifest(
        db_path: &std::path::Path,
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        fs: &Arc<dyn Fs>,
        opened_in_salvage_mode: &mut bool,
    ) -> MidgeResult<Manifest> {
        Self::load_manifest_within(
            db_path,
            memory_mode,
            recovery_policy,
            fs,
            opened_in_salvage_mode,
            None,
        )
    }

    fn load_manifest_within(
        _db_path: &std::path::Path,
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        fs: &Arc<dyn Fs>,
        opened_in_salvage_mode: &mut bool,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Manifest> {
        if memory_mode {
            return Ok(Manifest::default());
        }
        let load = |policy| {
            match scope {
            Some(scope) => cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy_within(
                fs, policy, scope,
            ),
            None => cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy_typed(fs, policy),
        }
        };
        match load(cntryl_midge_durability::RecoveryPolicy::Strict) {
            Ok(manifest) => {
                tracing::info!("manifest loaded from disk");
                Ok(manifest)
            }
            Err(error) => {
                if matches!(error, MidgeError::Timeout(_)) {
                    return Err(error);
                }
                if recovery_policy == cntryl_midge_durability::RecoveryPolicy::Strict {
                    return Err(MidgeError::RecoveryFailed(format!(
                        "failed to load manifest: {error}"
                    )));
                }
                *opened_in_salvage_mode = true;
                tracing::warn!(
                    "failed to load manifest strictly, retrying in salvage mode: {}",
                    error
                );
                load(cntryl_midge_durability::RecoveryPolicy::Salvage)
            }
        }
    }

    fn load_intent_log(
        memory_mode: bool,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        fs: &Arc<dyn Fs>,
        opened_in_salvage_mode: &mut bool,
    ) -> MidgeResult<Vec<IntentLogEntry>> {
        if memory_mode {
            return Ok(Vec::new());
        }
        match cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(
            fs,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        ) {
            Ok(intent_log) => Ok(intent_log),
            Err(error) => {
                if matches!(error, MidgeError::Timeout(_)) {
                    return Err(error);
                }
                if recovery_policy == cntryl_midge_durability::RecoveryPolicy::Strict {
                    return Err(MidgeError::RecoveryFailed(format!(
                        "failed to load intent log: {error}"
                    )));
                }
                *opened_in_salvage_mode = true;
                tracing::warn!(
                    error = %error,
                    "failed to load intent log strictly, repairing it in salvage mode"
                );
                cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::salvage_with_fs(fs)
                    .or_else(|salvage_error| {
                        if matches!(salvage_error, MidgeError::Timeout(_)) {
                            return Err(salvage_error);
                        }
                        tracing::warn!(
                            error = %salvage_error,
                            "failed to repair the intent log in salvage mode, starting empty; flushes can fail until a salvage open repairs it"
                        );
                        Ok(Vec::new())
                    })
            }
        }
    }

    fn bootstrap_column_families(
        manifest: &Manifest,
        memory_mode: bool,
    ) -> HashMap<u32, ColumnFamilyState> {
        let new_family = |id, name| {
            if memory_mode {
                ColumnFamilyState::in_memory()
            } else {
                ColumnFamilyState::new(id, name)
            }
        };
        let mut column_families = HashMap::new();
        column_families.insert(0, new_family(0, "default".into()));
        for cf_meta in &manifest.column_families {
            if cf_meta.id != 0 && cf_meta.deleted_at.is_none() {
                column_families.insert(cf_meta.id, new_family(cf_meta.id, cf_meta.name.clone()));
            }
        }
        column_families
    }

    fn recover_wal_state(
        memory_mode: bool,
        root: &Arc<dyn Fs>,
        replay_dir: &std::path::Path,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        manifest: &Manifest,
        column_families: HashMap<u32, ColumnFamilyState>,
        (writer_epoch, scope, wal_fence): (
            u64,
            Option<&DeadlineScope>,
            Option<crate::runtime::wal_history::WalHistoryFence>,
        ),
    ) -> MidgeResult<WalRecoveryState> {
        let mut wal_recovery = if memory_mode {
            Self::empty_wal_recovery(
                manifest,
                column_families,
                crate::runtime::wal_history::WalHistory::in_memory(writer_epoch),
            )
        } else {
            check_scope(scope, "WAL ledger")?;
            let wal = cntryl_midge_core::io::subdirectory(Arc::clone(root), "wal");
            let history = match wal_fence.as_ref() {
                Some(fence) => crate::runtime::wal_history::WalHistory::open_with_fence(
                    Arc::clone(&wal),
                    1,
                    writer_epoch,
                    fence,
                )?,
                None => crate::runtime::wal_history::WalHistory::open(
                    Arc::clone(&wal),
                    1,
                    writer_epoch,
                )?,
            };
            Self::replay_wal_storage_within(
                replay_dir,
                root,
                recovery_policy,
                manifest,
                column_families,
                scope,
                wal_fence.as_ref(),
                wal.as_ref(),
                history,
            )?
        };
        wal_recovery.recovered_sequence = wal_recovery
            .recovered_sequence
            .max(Self::manifest_visible_sequence_floor(manifest));
        Ok(wal_recovery)
    }

    #[allow(clippy::too_many_arguments)] // One recovery, its inputs and its ledger.
    fn replay_wal_storage_within(
        replay_dir: &std::path::Path,
        _root: &Arc<dyn Fs>,
        recovery_policy: cntryl_midge_durability::RecoveryPolicy,
        manifest: &Manifest,
        mut column_families: HashMap<u32, ColumnFamilyState>,
        scope: Option<&DeadlineScope>,
        wal_fence: Option<&crate::runtime::wal_history::WalHistoryFence>,
        storage: &dyn Fs,
        mut history: crate::runtime::wal_history::WalHistory,
    ) -> MidgeResult<WalRecoveryState> {
        check_scope(scope, "local WAL replay filesystem")?;
        let mut recovery_memtables = HashMap::new();
        let replay_policy = match recovery_policy {
            cntryl_midge_durability::RecoveryPolicy::Strict => {
                cntryl_midge_durability::wal::recovery::ReplayPolicy::Strict
            }
            cntryl_midge_durability::RecoveryPolicy::Salvage => {
                cntryl_midge_durability::wal::recovery::ReplayPolicy::SalvageValidPrefix
            }
        };
        // The local plan replays every ledger member (#844).
        let segments = cntryl_midge_durability::wal::recovery::ReplaySegments::from_ledger(
            history.ledger(),
            |id| {
                cntryl_midge_core::io::FsPath::new(cntryl_midge_durability::wal::segment_file_name(
                    id,
                ))
            },
        );
        let stats = cntryl_midge_durability::wal::recovery::replay_wal_with_frontiers_within(
            storage,
            &segments,
            &mut recovery_memtables,
            replay_policy,
            manifest.flush_frontiers(),
            scope,
        )?;
        let recovered_sequence =
            Self::settle_local_wal_outcome(storage, &mut history, wal_fence, &stats)?;
        check_scope(scope, "local WAL replay completion")?;
        Self::record_wal_recovery_stats(replay_dir, &stats);
        let opened_in_salvage_mode = stats.had_corruption;
        if opened_in_salvage_mode {
            tracing::warn!(
                replay_dir = ?replay_dir,
                "WAL recovery salvaged a valid prefix after corruption"
            );
        }
        Self::apply_recovered_memtables(&mut column_families, recovery_memtables);
        Ok(WalRecoveryState {
            column_families,
            recovered_sequence,
            history,
            records_replayed: stats.record_count,
            bytes_replayed: stats.bytes,
            opened_in_salvage_mode,
        })
    }

    pub(crate) fn settle_local_wal_outcome(
        storage: &dyn Fs,
        history: &mut crate::runtime::wal_history::WalHistory,
        wal_fence: Option<&crate::runtime::wal_history::WalHistoryFence>,
        stats: &cntryl_midge_durability::wal::recovery::RecoveryStats,
    ) -> MidgeResult<u64> {
        if let Some(tail) = &stats.tolerated_active_tail {
            // Fail the open under either policy: appending past a torn tail
            // would corrupt acknowledged writes, and salvage's fallback would
            // discard the state replay just recovered.
            Self::truncate_tolerated_active_tail(storage, tail, wal_fence).map_err(|error| {
                preserve_timeout(error, "failed to truncate torn active WAL tail")
            })?;
        }
        let mut recovered_sequence = stats.max_sequence.unwrap_or(0);
        if let Some(stop) = &stats.salvage_stop {
            let segment = stop.segment;
            // A segment replay took no record from leaves history whole.
            let set_aside =
                if cntryl_midge_durability::wal::format::holds_no_records(stop.valid_bytes) {
                    crate::runtime::wal_history::SetAside::From(segment)
                } else {
                    crate::runtime::wal_history::SetAside::After(
                        crate::runtime::wal_history::SalvageCut {
                            segment,
                            valid_bytes: stop.valid_bytes,
                        },
                    )
                };
            history.set_aside(set_aside, 0).map_err(|error| {
                preserve_timeout(error, "failed to set aside WAL beyond the salvage point")
            })?;
            recovered_sequence = recovered_sequence.max(stop.max_unreplayed_sequence.unwrap_or(0));
        }
        Ok(recovered_sequence)
    }

    /// Cut the active WAL back to its verified prefix before the writer
    /// reopens it for append. Otherwise new frames land after the torn bytes,
    /// and the next recovery sees mid-file corruption instead of a tail.
    fn truncate_tolerated_active_tail(
        storage: &dyn cntryl_midge_core::io::Fs,
        tail: &cntryl_midge_durability::wal::recovery::ToleratedActiveTail,
        wal_fence: Option<&crate::runtime::wal_history::WalHistoryFence>,
    ) -> MidgeResult<()> {
        let truncate = || {
            let discarded =
                cntryl_midge_core::io::truncate_durably(storage, &tail.path, tail.valid_bytes)
                    .map_err(FsError::into_midge)?;
            if discarded > 0 {
                tracing::warn!(
                    path = %tail.path,
                    discarded_bytes = discarded,
                    valid_bytes = tail.valid_bytes,
                    "truncated torn active WAL tail before reopening for append"
                );
            }
            Ok(())
        };
        match wal_fence {
            Some(fence) => fence.with_writer_effect(truncate),
            None => truncate(),
        }
    }

    fn record_wal_recovery_stats(
        replay_dir: &std::path::Path,
        stats: &cntryl_midge_durability::wal::recovery::RecoveryStats,
    ) {
        tracing::info!(
            records_recovered = stats.record_count,
            bytes_recovered = stats.bytes,
            max_sequence = ?stats.max_sequence,
            replay_dir = ?replay_dir,
            replay_ms = std::time::Duration::from_nanos(
                u64::try_from(stats.total_replay_ns).unwrap_or(u64::MAX),
            )
            .as_secs_f64()
                * 1_000.0,
            wal_read_ms = std::time::Duration::from_nanos(
                u64::try_from(stats.wal_read_ns).unwrap_or(u64::MAX),
            )
            .as_secs_f64()
                * 1_000.0,
            apply_ms = std::time::Duration::from_nanos(
                u64::try_from(stats.apply_ns).unwrap_or(u64::MAX),
            )
            .as_secs_f64()
                * 1_000.0,
            "WAL recovery completed successfully"
        );
    }

    pub(super) fn apply_recovered_memtables(
        column_families: &mut HashMap<u32, ColumnFamilyState>,
        recovery_memtables: HashMap<u32, Arc<SkipListMemtable>>,
    ) {
        for (cf_id, recovered_memtable) in recovery_memtables {
            if let Some(cf_state) = column_families.get_mut(&cf_id) {
                cf_state.memtable = recovered_memtable;
            } else {
                // WAL records cannot create schema. An unknown column family
                // belongs to a dropped or stale manifest generation and must
                // not be resurrected during recovery.
                tracing::warn!(cf_id, "ignoring WAL records for unknown column family");
            }
        }
    }

    fn handle_recovery_issue(&mut self, message: String) -> MidgeResult<bool> {
        self.check_startup_scope("recovery issue classification")?;
        if self.recovery_policy() == cntryl_midge_durability::RecoveryPolicy::Strict {
            return Err(MidgeError::RecoveryFailed(message));
        }

        self.mark_opened_in_salvage_mode();
        self.mark_persistence_anomaly();
        tracing::warn!("{}", message);
        Ok(false)
    }

    /// Verify a complete SST publication proof through one immutable file view.
    /// The checksum pass uses fixed-size ranges and never materializes a whole
    /// output locally or in memory. Metadata is decoded through the same pinned
    /// view so a replacement object cannot be mixed into one proof.
    pub(crate) fn validate_sst_fs_proof(
        fs: Arc<dyn Fs>,
        file_meta: &cntryl_midge_durability::metadata::intent::FileMeta,
    ) -> MidgeResult<()> {
        let path = cntryl_midge_core::io::FsPath::new(cntryl_midge_core::cloud_layout::object_key(
            &file_meta.name,
        ));
        let pinned = fs
            .immutable_read_view(&path)
            .map_err(FsError::into_midge)?
            .unwrap_or(fs);
        let file = pinned
            .open(
                &path,
                cntryl_midge_core::io::OpenOptions {
                    mode: cntryl_midge_core::io::OpenMode::ReadOnly,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .map_err(FsError::into_midge)?;
        let size = file.len().map_err(FsError::into_midge)?;
        // Recovery keeps readable data an older writer never proved, so a
        // manifest entry with no recorded size or CRC is accepted.
        cntryl_midge_table::sst::identity::SstIdentity::of_file(file.as_ref(), size, None)
            .and_then(|identity| {
                identity
                    .verify_against(
                        file_meta.expected_sst(),
                        None,
                        cntryl_midge_table::sst::identity::ProofPolicy::Legacy,
                    )
                    .map_err(|mismatch| {
                        MidgeError::RecoveryFailed(format!(
                            "recovery intent SST does not match its publication proof: {mismatch}"
                        ))
                    })
            })
            .map_err(|error| match error {
                MidgeError::Corruption(message) => MidgeError::RecoveryFailed(format!(
                    "recovery intent SST '{}' could not be read in full: {message}",
                    file_meta.name
                )),
                other => other,
            })?;
        drop(file);
        cntryl_midge_table::sst::fs::SstFileIo::open(&path.0, pinned)?;
        Ok(())
    }

    pub(crate) fn check_startup_scope(&self, context: &str) -> MidgeResult<()> {
        check_scope(self.startup_scope.as_ref(), context)
    }

    fn validate_recovered_sst(
        &mut self,
        file_meta: &cntryl_midge_durability::metadata::intent::FileMeta,
    ) -> MidgeResult<bool> {
        let fs = self.recovery_sst_fs.as_ref().unwrap_or(&self.fs).clone();
        match Self::validate_sst_fs_proof(fs, file_meta) {
            Ok(()) => Ok(true),
            Err(error @ MidgeError::Timeout(_)) => Err(error),
            Err(error) => self.handle_recovery_issue(format!(
                "recovery intent references missing or invalid SST '{}': {error}",
                file_meta.name
            )),
        }
    }

    fn validate_local_recovered_sst(
        &mut self,
        file_meta: &cntryl_midge_durability::metadata::intent::FileMeta,
    ) -> MidgeResult<bool> {
        match Self::validate_sst_fs_proof(Arc::clone(&self.fs), file_meta) {
            Ok(()) => Ok(true),
            Err(error @ MidgeError::Timeout(_)) => Err(error),
            Err(error) => self.handle_recovery_issue(format!(
                "recovery intent references missing or invalid local SST '{}': {error}",
                file_meta.name
            )),
        }
    }

    fn local_sst_exists(&self, sst_name: &str) -> MidgeResult<bool> {
        self.fs
            .exists(&cntryl_midge_core::io::FsPath::new(
                cntryl_midge_core::cloud_layout::object_key(sst_name),
            ))
            .map_err(FsError::into_midge)
    }

    fn delete_sst_if_exists(&mut self, sst_name: &str) -> MidgeResult<()> {
        self.check_startup_scope("recovery SST deletion")?;
        let path = cntryl_midge_core::io::FsPath::new(cntryl_midge_core::cloud_layout::object_key(
            sst_name,
        ));
        match self.fs.remove_file(&path) {
            Ok(()) | Err(FsError::NotFound(_)) => Ok(()),
            Err(error @ FsError::Timeout(_)) => Err(error.into_midge()),
            Err(error) => {
                if self.recovery_policy() == cntryl_midge_durability::RecoveryPolicy::Strict {
                    Err(MidgeError::RecoveryFailed(format!(
                        "failed to delete SST '{sst_name}' during recovery: {error}"
                    )))
                } else {
                    self.mark_opened_in_salvage_mode();
                    self.mark_persistence_anomaly();
                    tracing::warn!(
                        sst_name,
                        error = %error,
                        "failed to delete SST during salvage recovery"
                    );
                    Ok(())
                }
            }
        }
    }

    /// Whether the flush reached the manifest and its file has left it since.
    /// One edit adds the file and moves the frontier, so a covered flush with
    /// no file was compacted or dropped. Adding the file back could bring back
    /// deleted keys.
    pub(crate) fn flushed_file_was_replaced(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sequence: u64,
        sst_name: &str,
    ) -> bool {
        use cntryl_midge_durability::metadata::frontiers::FamilyFrontier;
        let covered = match self.manifest.flush_frontiers().get(cf_id) {
            Ok(FamilyFrontier::Live { through_sequence }) => through_sequence >= sequence,
            Ok(FamilyFrontier::Dropped) => true,
            Err(_) => false,
        };
        covered && !self.manifest_has_file(sst_name)
    }

    fn replay_flush_publish_intent(
        &mut self,
        phase: PublicationPhase,
        file_meta: &cntryl_midge_durability::metadata::intent::FileMeta,
    ) -> MidgeResult<bool> {
        if self.manifest_has_file(&file_meta.name) {
            tracing::info!(sst_name = %file_meta.name, "flush publish intent already reflected in manifest");
            return Ok(false);
        }

        match phase {
            PublicationPhase::OutputDurable => {
                if self.local_sst_exists(&file_meta.name)? {
                    if !self.validate_local_recovered_sst(file_meta)? {
                        return Ok(false);
                    }
                    self.delete_sst_if_exists(&file_meta.name)?;
                    tracing::info!(
                        sst_name = %file_meta.name,
                        "deleted orphan flush SST left behind before manifest publication"
                    );
                } else {
                    tracing::info!(
                        sst_name = %file_meta.name,
                        "flush publication intent references no remaining SST; treating it as an already-cleaned orphan"
                    );
                }
                Ok(false)
            }
            PublicationPhase::ManifestPublished => {
                if !self.validate_recovered_sst(file_meta)? {
                    return Ok(false);
                }

                self.append_manifest_add_sst(file_meta)?;
                let changed = self.insert_manifest_file_if_missing(file_meta);
                tracing::info!(
                    sst_name = %file_meta.name,
                    "replayed manifest-published flush intent"
                );
                Ok(changed)
            }
        }
    }

    fn replay_compaction_publish_intent(
        &mut self,
        phase: PublicationPhase,
        removed: &[String],
        added: &[cntryl_midge_durability::metadata::intent::FileMeta],
    ) -> MidgeResult<bool> {
        if removed.is_empty() {
            return self
                .handle_recovery_issue("compaction publication intent has no inputs".to_string());
        }

        let manifest_state = self.compaction_manifest_state(removed, added);
        match (phase, manifest_state) {
            (PublicationPhase::OutputDurable, CompactionManifestState::Prepublication) => {
                for file_meta in added {
            self.check_startup_scope("compaction intent proof")?;
                    if !self.local_sst_exists(&file_meta.name)? {
                        continue;
                    }
                    if !self.validate_local_recovered_sst(file_meta)? {
                        return Ok(false);
                    }
                    self.delete_sst_if_exists(&file_meta.name)?;
                }
                tracing::info!(
                    removed_count = removed.len(),
                    added_count = added.len(),
                    "rolled back output-durable compaction before manifest publication"
                );
                Ok(false)
            }
            (
                PublicationPhase::OutputDurable | PublicationPhase::ManifestPublished,
                CompactionManifestState::Published,
            ) => {
                for file_meta in added {
            self.check_startup_scope("compaction intent proof")?;
                    if !self.validate_recovered_sst(file_meta)? {
                        return Ok(false);
                    }
                }
                for sst_name in removed {
                    self.delete_sst_if_exists(sst_name)?;
                }
                Ok(false)
            }
            (PublicationPhase::ManifestPublished, CompactionManifestState::Prepublication) => {
                for file_meta in added {
            self.check_startup_scope("compaction intent proof")?;
                    if !self.validate_recovered_sst(file_meta)? {
                        return Ok(false);
                    }
                }
                self.append_manifest_compaction_batch(removed, added)?;
                let manifest_changed = self.apply_compaction_to_manifest(removed, added);
                for sst_name in removed {
                    self.delete_sst_if_exists(sst_name)?;
                }
                tracing::info!(
                    removed_count = removed.len(),
                    added_count = added.len(),
                    "replayed manifest-published compaction into manifest"
                );
                Ok(manifest_changed)
            }
            (_, CompactionManifestState::Partial) => self.handle_recovery_issue(format!(
                "compaction publication intent has partial manifest visibility (phase={phase:?}, removed={removed:?})"
            )),
        }
    }

    fn compaction_output_is_superseded_by_published_retry(
        &self,
        current_index: usize,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        removed: &[String],
        added: &[cntryl_midge_durability::metadata::intent::FileMeta],
        intents: &[cntryl_midge_durability::metadata::intent::IntentLogEntry],
    ) -> bool {
        intents.iter().enumerate().any(|(index, intent)| {
            if index == current_index {
                return false;
            }
            let cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: retry_phase,
                cf_id: retry_cf_id,
                removed: retry_removed,
                added: retry_added,
            } = intent
            else {
                return false;
            };

            *retry_cf_id == cf_id
                && Self::same_file_name_set(
                    retry_removed.iter().map(String::as_str),
                    removed.iter().map(String::as_str),
                )
                && !Self::same_file_name_set(
                    retry_added.iter().map(|meta| meta.name.as_str()),
                    added.iter().map(|meta| meta.name.as_str()),
                )
                && (*retry_phase == PublicationPhase::ManifestPublished
                    || self.compaction_manifest_state(retry_removed, retry_added)
                        == CompactionManifestState::Published)
        })
    }

    fn compaction_retry_groups_are_unambiguous(
        &mut self,
        intents: &[cntryl_midge_durability::metadata::intent::IntentLogEntry],
    ) -> MidgeResult<bool> {
        for (left_index, left) in intents.iter().enumerate() {
            self.check_startup_scope("compaction intent groups")?;
            let cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: left_phase,
                cf_id: left_cf_id,
                removed: left_removed,
                added: left_added,
            } = left
            else {
                continue;
            };
            for right in intents.iter().skip(left_index + 1) {
                self.check_startup_scope("compaction intent groups")?;
                let cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                    phase: right_phase,
                    cf_id: right_cf_id,
                    removed: right_removed,
                    added: right_added,
                } = right
                else {
                    continue;
                };
                let same_inputs = left_cf_id == right_cf_id
                    && Self::same_file_name_set(
                        left_removed.iter().map(String::as_str),
                        right_removed.iter().map(String::as_str),
                    );
                let different_outputs = !Self::same_file_name_set(
                    left_added.iter().map(|meta| meta.name.as_str()),
                    right_added.iter().map(|meta| meta.name.as_str()),
                );
                if !same_inputs || !different_outputs {
                    continue;
                }

                let both_declared_published = *left_phase == PublicationPhase::ManifestPublished
                    && *right_phase == PublicationPhase::ManifestPublished;
                let both_manifest_visible = self
                    .compaction_manifest_state(left_removed, left_added)
                    == CompactionManifestState::Published
                    && self.compaction_manifest_state(right_removed, right_added)
                        == CompactionManifestState::Published;
                if both_declared_published || both_manifest_visible {
                    return self.handle_recovery_issue(format!(
                        "multiple compaction retries claim publication authority for column family {left_cf_id} and inputs {left_removed:?}"
                    ));
                }
            }
        }
        Ok(true)
    }

    fn roll_back_superseded_compaction_output(
        &mut self,
        added: &[cntryl_midge_durability::metadata::intent::FileMeta],
    ) -> MidgeResult<()> {
        for file_meta in added {
            self.check_startup_scope("compaction intent proof")?;
            if self.manifest_has_file(&file_meta.name) || !self.local_sst_exists(&file_meta.name)? {
                continue;
            }
            if !self.validate_local_recovered_sst(file_meta)? {
                return Ok(());
            }
            self.delete_sst_if_exists(&file_meta.name)?;
        }
        tracing::info!(
            added_count = added.len(),
            "rolled back superseded output-durable compaction retry"
        );
        Ok(())
    }

    fn reject_compaction_for_inactive_column_family(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        added: &[cntryl_midge_durability::metadata::intent::FileMeta],
    ) -> MidgeResult<()> {
        for file_meta in added {
            self.check_startup_scope("compaction intent proof")?;
            if self.manifest_has_file(&file_meta.name) || !self.local_sst_exists(&file_meta.name)? {
                continue;
            }
            if !self.validate_local_recovered_sst(file_meta)? {
                return Ok(());
            }
            self.delete_sst_if_exists(&file_meta.name)?;
        }
        self.mark_persistence_anomaly();
        tracing::warn!(
            cf_id,
            added_count = added.len(),
            "rejected compaction publication intent for inactive column family"
        );
        Ok(())
    }

    fn compaction_manifest_state(
        &self,
        removed: &[String],
        added: &[cntryl_midge_durability::metadata::intent::FileMeta],
    ) -> CompactionManifestState {
        let all_inputs_present = removed.iter().all(|name| self.manifest_has_file(name));
        let all_inputs_absent = removed.iter().all(|name| !self.manifest_has_file(name));
        let all_outputs_present = added
            .iter()
            .all(|file_meta| self.manifest_has_file(&file_meta.name));
        let all_outputs_absent = added
            .iter()
            .all(|file_meta| !self.manifest_has_file(&file_meta.name));

        if all_inputs_present && all_outputs_absent {
            CompactionManifestState::Prepublication
        } else if all_inputs_absent && all_outputs_present {
            CompactionManifestState::Published
        } else {
            CompactionManifestState::Partial
        }
    }

    /// Return durable, non-authoritative compaction outputs that may have
    /// reached remote storage and must be removed before replay clears their
    /// intent. The caller validates object identity before deletion.
    pub(crate) fn non_authoritative_compaction_outputs_for_remote_cleanup(
        &self,
    ) -> MidgeResult<Vec<cntryl_midge_durability::metadata::intent::FileMeta>> {
        let intents = &self.intent_log;
        let mut candidates = std::collections::BTreeMap::<
            String,
            cntryl_midge_durability::metadata::intent::FileMeta,
        >::new();

        for (intent_index, intent) in intents.iter().enumerate() {
            self.check_startup_scope("intent replay decision")?;
            let cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase,
                cf_id,
                removed,
                added,
            } = intent
            else {
                continue;
            };
            if *phase != PublicationPhase::OutputDurable {
                continue;
            }
            // A committed CF drop removes the compaction inputs from the
            // manifest before startup can classify this OutputDurable intent.
            // In that state the usual input-present prepublication proof is
            // unavailable, but an output absent from the manifest cannot be
            // authoritative for an inactive, monotonically identified CF.
            // Keep the object-identity validation at the deletion boundary.
            let inactive_output_set = self.get_cf(*cf_id).is_none()
                && added
                    .iter()
                    .all(|file_meta| !self.manifest_has_file(&file_meta.name));
            let non_authoritative = self.compaction_manifest_state(removed, added)
                == CompactionManifestState::Prepublication
                || self.compaction_output_is_superseded_by_published_retry(
                    intent_index,
                    *cf_id,
                    removed,
                    added,
                    intents,
                )
                || inactive_output_set;
            if !non_authoritative {
                continue;
            }

            for file_meta in added {
                self.check_startup_scope("compaction intent proof")?;
                if self.manifest_has_file(&file_meta.name) {
                    continue;
                }
                if let Some(existing) = candidates.get(&file_meta.name) {
                    if existing.size_bytes != file_meta.size_bytes
                        || existing.content_crc32c != file_meta.content_crc32c
                        || existing.cf_id != file_meta.cf_id
                    {
                        return Err(MidgeError::Corruption(format!(
                            "conflicting remote cleanup proofs for compaction output '{}'",
                            file_meta.name
                        )));
                    }
                } else {
                    candidates.insert(file_meta.name.clone(), file_meta.clone());
                }
            }
        }

        Ok(candidates.into_values().collect())
    }

    fn record_intent_replay(&mut self) {
        self.diagnostics.record(|m| {
            m.record_intent_log_replay(self.intent_log.len() as u64);
        });

        self.recovery_stats.intent_log_replay_runs =
            self.recovery_stats.intent_log_replay_runs.saturating_add(1);
        self.recovery_stats.intent_log_entries_replayed = self
            .recovery_stats
            .intent_log_entries_replayed
            .saturating_add(self.intent_log.len() as u64);

        tracing::info!(
            intent_count = self.intent_log.len(),
            "replaying intent log during recovery"
        );
    }

    fn replay_sst_move_intent(
        &self,
        phase: PublicationPhase,
        captured: &[cntryl_midge_durability::metadata::FileMeta],
        target: u32,
    ) -> MidgeResult<()> {
        if self.sst_move_lost_its_family(captured) {
            tracing::info!(
                cf_id = captured[0].cf_id,
                source_count = captured.len(),
                "discarded a leftover SST move of a dropped column family"
            );
            return Ok(());
        }
        // The journal alone changes authority. A pre-edit intent retains all
        // sources; a published intent must already be fully reflected.
        let reflected = cntryl_midge_durability::metadata::manifest::validate_sst_move(
            &self.manifest.files,
            captured,
            target,
        )?;
        if phase == PublicationPhase::ManifestPublished && !reflected {
            return Err(MidgeError::RecoveryFailed(
                "published logical SST move has no matching durable edit".into(),
            ));
        }
        Ok(())
    }

    /// Replay intent log to recover incomplete mutations
    /// Called during startup to apply any interrupted manifest or durability changes
    pub fn replay_intent_log(&mut self) -> MidgeResult<()> {
        self.check_startup_scope("intent replay")?;
        if self.intent_log.is_empty() {
            return Ok(());
        }

        self.record_intent_replay();

        let intents = self.intent_log.clone();
        let compaction_replay_safe = self.compaction_retry_groups_are_unambiguous(&intents)?;
        let mut manifest_changed = false;

        for (intent_index, intent) in intents.iter().enumerate() {
            self.check_startup_scope("intent replay decision")?;
            match intent {
                cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                    cf_id,
                    sequence,
                    file_meta,
                    ..
                } if self.flushed_file_was_replaced(*cf_id, *sequence, &file_meta.name) => {
                    tracing::info!(
                        sst_name = %file_meta.name,
                        "flushed file was already replaced; leaving it out of the manifest"
                    );
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                    phase,
                    file_meta,
                    ..
                } => {
                    manifest_changed |= self.replay_flush_publish_intent(*phase, file_meta)?;
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                    phase,
                    cf_id,
                    removed,
                    added,
                } => {
                    if !compaction_replay_safe {
                        continue;
                    }
                    if added.iter().any(|file_meta| file_meta.cf_id != *cf_id) {
                        let _ = self.handle_recovery_issue(format!(
                            "compaction publication intent for column family {cf_id} contains output metadata for another family"
                        ))?;
                        continue;
                    }
                    if self.get_cf(*cf_id).is_none() {
                        self.reject_compaction_for_inactive_column_family(*cf_id, added)?;
                        continue;
                    }
                    if *phase == PublicationPhase::OutputDurable
                        && self.compaction_output_is_superseded_by_published_retry(
                            intent_index,
                            *cf_id,
                            removed,
                            added,
                            &intents,
                        )
                    {
                        self.roll_back_superseded_compaction_output(added)?;
                        continue;
                    }
                    manifest_changed |=
                        self.replay_compaction_publish_intent(*phase, removed, added)?;
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::MoveSstsPublish {
                    phase,
                    captured,
                    target_level,
                } => {
                    self.replay_sst_move_intent(*phase, captured, *target_level)?;
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionApplied {
                    removed,
                    added,
                } => {
                    manifest_changed |= self.replay_compaction_publish_intent(
                        PublicationPhase::ManifestPublished,
                        removed,
                        added,
                    )?;
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded {
                    file_meta,
                } => {
                    manifest_changed |= self.replay_flush_publish_intent(
                        PublicationPhase::ManifestPublished,
                        file_meta,
                    )?;
                }
                _ => {
                    // Other intents (WalSynced, DataUploaded, etc.) don't require replay
                    // They are informational and don't affect the recoverable state
                }
            }
        }

        self.finish_intent_replay(manifest_changed)
    }

    fn finish_intent_replay(&mut self, manifest_changed: bool) -> MidgeResult<()> {
        if manifest_changed {
            if let Err(error) = self.persist_manifest_checkpoint() {
                if matches!(error, MidgeError::Timeout(_)) {
                    return Err(error);
                }
                let _ = self.handle_recovery_issue(format!(
                    "failed to persist manifest checkpoint after intent replay: {error}"
                ))?;
            }
        }

        self.restore_sequence_floor_from_manifest();

        // Clear the intent log after successful replay
        // New intents will be written during normal operation
        self.check_startup_scope("intent log clear")?;
        if !self.is_memory_mode() {
            let cleared = self.manifest_store.with_write_authority(|| {
                cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_for_selected_format(
                    &self.fs,
                    &[],
                    self.manifest_store.uses_format_10(),
                )
            });
            if let Err(error) = cleared {
                if self.manifest_store.uses_format_10() {
                    self.fence_metadata_until_reloaded();
                    return Err(error);
                }
                if matches!(error, MidgeError::Timeout(_))
                    || crate::runtime::actors::wal::WalActor::is_authority_failure(&error)
                {
                    return Err(error);
                }
                let _ = self.handle_recovery_issue(format!(
                    "failed to clear intent log after replay: {error}"
                ))?;
            }
        }
        self.check_startup_scope("intent replay completion")?;
        self.intent_log.clear();

        // Intent replay may install authority absent from the base manifest
        // used to construct the initial read cut. Publish only that installed
        // manifest proof after the whole repair succeeds, never an allocation
        // or an incomplete replay unit.
        self.applied_sequence = self
            .applied_sequence
            .max(Self::manifest_visible_sequence_floor(&self.manifest));

        tracing::info!("intent log replay complete and cleared");
        Ok(())
    }
}

#[cfg(test)]
mod salvage_quarantine_tests {
    use super::*;
    use std::io::Write as _;

    fn frame(key: &'static [u8], seq: u64) -> Vec<u8> {
        let record = cntryl_midge_durability::wal::WalRecord::new(
            cntryl_midge_durability::wal::types::WalOpKind::Put,
            bytes::Bytes::from_static(key),
            Some(bytes::Bytes::from_static(b"value")),
            seq,
        );
        let payload =
            cntryl_midge_durability::wal::encoding::encode(&record).expect("encode record");
        let mut frame = Vec::new();
        cntryl_midge_durability::wal::frame::append_frame(&mut frame, &payload)
            .expect("frame record");
        frame
    }

    fn frame_with_value(key: &'static [u8], value: &'static [u8], seq: u64) -> Vec<u8> {
        let record = cntryl_midge_durability::wal::WalRecord::new(
            cntryl_midge_durability::wal::types::WalOpKind::Put,
            bytes::Bytes::from_static(key),
            Some(bytes::Bytes::from_static(value)),
            seq,
        );
        let payload =
            cntryl_midge_durability::wal::encoding::encode(&record).expect("encode record");
        let mut frame = Vec::new();
        cntryl_midge_durability::wal::frame::append_frame(&mut frame, &payload)
            .expect("frame record");
        frame
    }

    /// Sealed segment 1 writes `k` at sequence 7; open segment 2 writes a
    /// different value for `k` at the same sequence.
    fn conflicting_repeated_sequence(wal_dir: &std::path::Path) {
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(1)),
            &[frame_with_value(b"k", b"a", 7)],
        );
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(2)),
            &[frame_with_value(b"k", b"b", 7)],
        );
        record_history(wal_dir, &[1], 2);
    }

    /// Record `sealed`, then `open`, as the WAL history under `wal_dir`.
    fn record_history(wal_dir: &std::path::Path, sealed: &[u64], open: u64) {
        crate::runtime::wal_history::fixture::record_at(
            wal_dir.parent().expect("database root"),
            sealed,
            open,
        )
        .expect("record WAL history");
    }

    /// Recover the WAL under `wal_dir` the way opening the database does.
    fn recover(
        wal_dir: &std::path::Path,
        policy: cntryl_midge_durability::RecoveryPolicy,
    ) -> MidgeResult<WalRecoveryState> {
        RuntimeState::recover_wal_state(
            false,
            &cntryl_midge_core::io::real::test_root(wal_dir.parent().expect("database root")),
            wal_dir,
            policy,
            &Manifest::default(),
            HashMap::new(),
            (0, None, None),
        )
    }

    /// The ledger the recovery left, as `(sealed members, open segment)`.
    fn history_of(recovered: &WalRecoveryState) -> (Vec<u64>, u64) {
        let ledger = recovered.history.ledger();
        (ledger.sealed().collect(), ledger.open_segment())
    }

    /// Segments 1..=3 write `k` at 1, `k` again at 2 and `z` at 3, as
    /// recorded history, with segment 3 open; then segment 2's file is lost.
    fn history_missing_its_middle_segment(wal_dir: &std::path::Path) {
        for (id, key, value) in [(1, b"k", b"a"), (2, b"k", b"b"), (3, b"z", b"z")] {
            write(
                &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(id)),
                &[frame_with_value(key, value, id)],
            );
        }
        record_history(wal_dir, &[1, 2], 3);
        std::fs::remove_file(wal_dir.join(cntryl_midge_durability::wal::segment_file_name(2)))
            .expect("lose segment 2");
    }

    #[test]
    fn should_fail_strict_recovery_when_a_ledger_member_file_is_missing() {
        // Arrange: replaying 1 then 3 would skip 2's writes and keep 3's.
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        history_missing_its_middle_segment(&wal_dir);

        // Act
        let result = recover(&wal_dir, cntryl_midge_durability::RecoveryPolicy::Strict);

        // Assert
        match result {
            Err(MidgeError::RecoveryFailed(_) | MidgeError::Corruption(_)) => {}
            Err(error) => panic!("unexpected error class: {error}"),
            Ok(recovered) => panic!(
                "strict recovery replayed {} records past a missing member",
                recovered.records_replayed
            ),
        }
    }

    #[test]
    fn should_stop_salvage_at_a_missing_ledger_member() {
        // Arrange
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        history_missing_its_middle_segment(&wal_dir);

        // Act
        let recovered = recover(&wal_dir, cntryl_midge_durability::RecoveryPolicy::Salvage)
            .expect("salvage opens");

        // Assert: history keeps segment 1 and continues past every id it
        // handed out; segment 3 is set aside, not replayed after the hole.
        assert!(recovered.opened_in_salvage_mode);
        assert_eq!(history_of(&recovered), (vec![1], 4));
        assert_eq!(recovered.records_replayed, 1);
        assert!(recovered.recovered_sequence >= 3);
    }

    #[test]
    fn should_reject_conflicting_repeated_sequence_when_replaying_local_wal() {
        // Arrange: the same sequence carrying two values breaks MVCC; local
        // and cloud replay must refuse it the same way (#524).
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        conflicting_repeated_sequence(&wal_dir);

        // Act
        let result = recover(&wal_dir, cntryl_midge_durability::RecoveryPolicy::Strict);

        // Assert
        let Err(error) = result else {
            panic!("strict replay must reject a conflicting repeated sequence");
        };
        assert!(
            error
                .to_string()
                .contains("conflicting or repeated WAL sequence 7"),
            "{error}"
        );
    }

    #[test]
    fn should_keep_prefix_when_salvage_meets_conflicting_repeated_sequence() {
        // Arrange
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        conflicting_repeated_sequence(&wal_dir);

        // Act
        let recovered = salvage_replay(&wal_dir);

        // Assert: the first write survives and replay stops at the
        // conflicting frame, which is not counted as replayed.
        assert!(recovered.opened_in_salvage_mode);
        assert_eq!(recovered.records_replayed, 1);
    }

    #[test]
    fn should_raise_sequence_floor_over_frames_after_a_record_level_salvage_stop() {
        // Arrange: all four frames are individually readable. Replay stops
        // at the conflicting second frame, leaving the later two quarantined.
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(1)),
            &[
                frame_with_value(b"k", b"a", 7),
                frame_with_value(b"k", b"b", 7),
                frame_with_value(b"x", b"x", 8),
                frame_with_value(b"y", b"y", 9),
            ],
        );
        record_history(&wal_dir, &[], 1);

        // Act
        let recovered = salvage_replay(&wal_dir);

        // Assert
        assert!(recovered.opened_in_salvage_mode);
        assert_eq!(recovered.records_replayed, 1);
        assert!(
            recovered.recovered_sequence >= 9,
            "new writes must not reuse quarantined sequences: {}",
            recovered.recovered_sequence
        );
    }

    fn write(path: &std::path::Path, parts: &[Vec<u8>]) {
        let mut file = std::fs::File::create(path).expect("create wal file");
        for part in parts {
            file.write_all(part).expect("write wal bytes");
        }
        file.sync_all().expect("sync wal file");
    }

    /// Sealed segment 3 holds two good frames, then a CRC-corrupt frame,
    /// then a good one; sealed segment 4 and open segment 5 hold later
    /// sequences salvage never reaches.
    fn corrupt_middle_segment(wal_dir: &std::path::Path) -> Vec<u8> {
        let prefix = [frame(b"a", 1), frame(b"b", 2)];
        let mut corrupt = frame(b"c", 3);
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xFF;
        let prefix_bytes = prefix.concat();
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(3)),
            &[
                prefix[0].clone(),
                prefix[1].clone(),
                corrupt,
                frame(b"d", 4),
            ],
        );
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(4)),
            &[frame(b"e", 5)],
        );
        write(
            &wal_dir.join(cntryl_midge_durability::wal::segment_file_name(5)),
            &[frame(b"f", 6)],
        );
        record_history(wal_dir, &[3, 4], 5);
        prefix_bytes
    }

    fn salvage_replay(wal_dir: &std::path::Path) -> WalRecoveryState {
        recover(wal_dir, cntryl_midge_durability::RecoveryPolicy::Salvage).expect("salvage replay")
    }

    #[test]
    fn should_set_aside_unreplayed_wal_when_salvage_stops_at_corrupt_segment() {
        // Arrange
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        let prefix = corrupt_middle_segment(&wal_dir);
        let header_len = cntryl_midge_durability::wal::format::HEADER_LEN;

        // Act
        let recovered = salvage_replay(&wal_dir);

        // Assert
        assert!(recovered.opened_in_salvage_mode);
        assert!(
            recovered.recovered_sequence >= 6,
            "new writes must stay above sequences set aside: {}",
            recovered.recovered_sequence
        );
        // The stop segment keeps its replayed prefix, sealed by a footer.
        let cut = std::fs::read(wal_dir.join(cntryl_midge_durability::wal::segment_file_name(3)))
            .expect("stop segment keeps its replayed prefix");
        assert_eq!(
            &cut[header_len..header_len + prefix.len()],
            prefix.as_slice()
        );
        assert_eq!(
            cntryl_midge_durability::wal::format::segment::footer_link(&cut)
                .expect("the cut segment decodes")
                .map(|link| link.last_seq),
            Some(2)
        );
        assert_eq!(
            history_of(&recovered),
            (vec![3], 6),
            "history continues in a new segment after the replayed prefix"
        );
        assert!(!wal_dir
            .join(cntryl_midge_durability::wal::segment_file_name(4))
            .exists());
        assert!(!wal_dir
            .join(cntryl_midge_durability::wal::segment_file_name(5))
            .exists());
        let quarantine = std::fs::read_dir(&wal_dir)
            .expect("read wal dir")
            .filter_map(Result::ok)
            .find(|entry| entry.file_name().to_string_lossy().starts_with("salvaged-"))
            .expect("quarantine directory")
            .path();
        for id in [3, 4, 5] {
            let name = cntryl_midge_durability::wal::segment_file_name(id);
            assert!(quarantine.join(&name).exists(), "{name} must be preserved");
        }
        assert!(
            std::fs::metadata(quarantine.join(cntryl_midge_durability::wal::segment_file_name(3)))
                .expect("stop segment copy")
                .len()
                > (header_len + prefix.len()) as u64,
            "the stop segment copy keeps the bytes salvage cut"
        );
    }

    #[test]
    fn should_reopen_strictly_after_salvage_sets_aside_unreplayed_wal() {
        // Arrange
        let directory = tempfile::tempdir().expect("temp dir");
        let wal_dir = directory.path().join("wal");
        std::fs::create_dir(&wal_dir).expect("create wal dir");
        corrupt_middle_segment(&wal_dir);
        let (_, open) = history_of(&salvage_replay(&wal_dir));
        // A write after salvage lands in the new open segment, after its
        // header.
        let mut segment = std::fs::OpenOptions::new()
            .append(true)
            .open(wal_dir.join(cntryl_midge_durability::wal::segment_file_name(open)))
            .expect("open the new open segment");
        segment
            .write_all(&frame(b"after", 7))
            .expect("append a write after salvage");
        segment.sync_all().expect("sync the new open segment");

        // Act
        let reopened = recover(&wal_dir, cntryl_midge_durability::RecoveryPolicy::Strict);

        // Assert
        let reopened = reopened.expect("writes after salvage must not sit behind corruption");
        assert!(!reopened.opened_in_salvage_mode);
        assert_eq!(reopened.recovered_sequence, 7);
    }
}
