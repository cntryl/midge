//! Assemble runtime state from what startup recovered.

use super::{
    Arc, ColumnFamilyState, CompactionState, Fs, HashMap, Manifest, MidgeResult, RecoveryStatus,
    RuntimeDiagnostics, RuntimeMode, RuntimePersistence, RuntimeState, SnapshotPinRegistry,
    SnapshotState, TransactionCoordination, WalRecoveryState, WalState, WritePressureState,
};
use cntryl_midge_core::common::DeadlineScope;
#[cfg(test)]
use cntryl_midge_core::io::FsError;
use cntryl_midge_durability::metadata::accounting::{Medium, Owner};

fn check_scope(scope: Option<&DeadlineScope>, context: &str) -> MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check(context))
}

impl RuntimeState {
    /// Create new runtime state with the given database path.
    /// If `memory_mode` is true, filesystem is never touched.
    #[cfg(test)]
    pub fn new(db_path: std::path::PathBuf, memory_mode: bool) -> Self {
        Self::try_new(db_path, memory_mode).expect("runtime state initialization failed")
    }

    /// Recover runtime state from a host directory, or from memory.
    #[cfg(test)]
    pub fn try_new(db_path: impl AsRef<std::path::Path>, memory_mode: bool) -> MidgeResult<Self> {
        use cntryl_midge_core::common::resource_budget::ResourceBudget;
        let db_path = db_path.as_ref();
        if memory_mode {
            let fs = Arc::new(cntryl_midge_core::io::MockFs::new());
            return Self::in_memory(db_path, fs, 0, None);
        }
        let fs =
            Arc::new(cntryl_midge_core::io::RealFs::new(db_path).map_err(FsError::into_midge)?);
        Self::try_from(super::LocalStartup {
            db_path,
            fs,
            owner: *uuid::Uuid::new_v4().as_bytes(),
            memory: &ResourceBudget::new(64 * 1024 * 1024),
            timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        })
    }

    /// An in-memory database starts empty. It never discovers an on-disk
    /// format or enters the persistent engine's recovery path.
    pub(crate) fn in_memory(
        db_path: &std::path::Path,
        root: Arc<dyn Fs>,
        writer_epoch: u64,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        check_scope(scope, "in-memory startup")?;
        let fs = match scope {
            Some(scope) => cntryl_midge_core::io::scope_fs(root, scope.clone()),
            None => root,
        };
        let recovered = WalRecoveryState {
            column_families: HashMap::from([(0, ColumnFamilyState::in_memory())]),
            recovered_sequence: 0,
            records_replayed: 0,
            bytes_replayed: 0,
        };
        let mut state = Self::assemble_recovery(db_path, RuntimePersistence::Memory, recovered, fs);
        state.writer_epoch = writer_epoch;
        check_scope(scope, "in-memory startup")?;
        Ok(state)
    }

    pub(super) fn assemble_recovery(
        db_path: &std::path::Path,
        persistence: RuntimePersistence,
        wal_recovery: WalRecoveryState,
        fs: Arc<dyn Fs>,
    ) -> Self {
        #[cfg(not(test))]
        let _ = db_path;
        let recovered_memtable_bytes = Self::recovered_memtable_bytes(&wal_recovery);
        let recovery_stats = super::RecoveryStats {
            wal_recovery_records_replayed: wal_recovery.records_replayed,
            wal_recovery_bytes_replayed: wal_recovery.bytes_replayed,
            ..Default::default()
        };

        let accounting_medium = if persistence.is_memory() {
            Medium::MemoryOnly
        } else {
            Medium::Persistent
        };
        let mut state = Self {
            #[cfg(test)]
            db_path: db_path.to_path_buf(),
            sequence: wal_recovery.recovered_sequence,
            applied_sequence: wal_recovery.recovered_sequence,
            partial_apply_prefix: false,
            transaction: TransactionCoordination {
                next_id: 0,
                pending_started_at: None,
            },
            column_families: wal_recovery.column_families,
            manifest: super::ManifestRuntimeState::new(Manifest::default()),
            fs,
            accounting: Owner::selected_root(),
            accounting_medium,
            ttl_clock: Arc::new(cntryl_midge_core::common::time::ObservedClock::default()),
            wal: WalState {
                frontiers: crate::runtime::frontiers::WalFrontiers::recovered_at(
                    wal_recovery.recovered_sequence,
                ),
                ..WalState::default()
            },
            compaction: CompactionState::default(),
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
            recovery: RecoveryStatus::default(),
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
        state.record_recovery_metrics();
        state.reinitialize_active_memtable_segment_tracking();
        state
    }

    pub(crate) fn record_recovery_metrics(&self) {
        self.diagnostics.record(|metrics| {
            metrics.record_wal_recovery(
                self.recovery_stats.wal_recovery_records_replayed,
                self.recovery_stats.wal_recovery_bytes_replayed,
            );
        });
    }

    pub(super) fn record_intent_replay(&mut self, entries: usize) {
        if entries == 0 {
            return;
        }
        self.diagnostics.record(|m| {
            m.record_intent_log_replay(entries as u64);
        });
        let stats = &mut self.recovery_stats;
        stats.intent_log_replay_runs = stats.intent_log_replay_runs.saturating_add(1);
        stats.intent_log_entries_replayed = stats
            .intent_log_entries_replayed
            .saturating_add(entries as u64);
        tracing::info!(
            intent_count = entries,
            "replaying pending edits during recovery"
        );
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
}
