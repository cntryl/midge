//! Assemble the runtime directly from the verified WAL and family
//! catalog. Do not run ledger replay, directory repair or legacy cleanup.
use super::{
    recovery::RecoveredStartup, Arc, CloudStartup, ColumnFamilyState, HashMap, LocalStartup,
    MidgeError, MidgeResult, RuntimePersistence, RuntimeState, WalRecoveryState, WalState,
};
use crate::runtime::memory::EngineMemory;
use crate::runtime::wal_history::WalHistory;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::Fs;
use cntryl_midge_durability::selection::{local, Catalog, RecoveredWal, Root};
use cntryl_midge_durability::RecoveryPolicy;
use std::path::Path;

#[cfg(test)]
impl TryFrom<LocalStartup<'_>> for RuntimeState {
    type Error = MidgeError;

    fn try_from(startup: LocalStartup<'_>) -> MidgeResult<Self> {
        let (journal, replay) = local::open(
            startup.fs.clone(),
            startup.owner,
            startup.memory,
            startup.timeout,
        )?;
        Self::from_local_journal(startup, journal, replay, None)
    }
}

impl RuntimeState {
    pub(crate) fn from_local_journal(
        startup: LocalStartup<'_>,
        journal: local::Journal,
        replay: RecoveredWal,
        pools: Option<&EngineMemory>,
    ) -> MidgeResult<Self> {
        let LocalStartup {
            db_path,
            fs,
            owner,
            memory,
            timeout,
        } = startup;
        let counters = journal.wal_counters();
        let recovered_intents = journal.recovered_intents();
        let mut wal = WalState::try_from((journal, memory.clone()))?;
        let selected = Arc::new(wal.local_catalog()?.selected(timeout)?);
        if selected.root().owner != owner || !selected.belongs_to(&fs) {
            return Err(MidgeError::Fenced("foreign local journal".into()));
        }
        // The new local claim may rotate the WAL or reserve fresh IDs, but
        // it must preserve the exact catalog used to filter replay.
        let root = selected.root();
        if replay.root.database != root.database
            || replay.root.manifest != root.manifest
            || replay.root.intents != root.intents
        {
            return Err(MidgeError::Fenced(
                "catalog changed after local replay".into(),
            ));
        }
        let recovered = selected_recovery(root, selected.catalog(), replay, 0)?;
        wal.frontiers =
            crate::runtime::frontiers::WalFrontiers::recovered_at(recovered.wal.recovered_sequence);
        let mut state = Self::assemble_selected(db_path, fs, wal, root.epoch, recovered, pools)?;
        state.diagnostics.attach(&counters);
        let budget = state.local_view_budget()?;
        state.install_local_views(selected, &budget)?;
        state.record_intent_replay(recovered_intents);
        Ok(state)
    }
}

impl TryFrom<CloudStartup<'_>> for RuntimeState {
    type Error = MidgeError;

    fn try_from(startup: CloudStartup<'_>) -> MidgeResult<Self> {
        let CloudStartup {
            db_path,
            fs,
            writer,
            cache,
            mut replay,
            memory,
            timeout,
            deadline,
        } = startup;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud startup deadline expired".into()));
        }
        writer.check_cache_binding(&cache, &fs)?;
        let diagnostics = Arc::new(super::RuntimeDiagnostics::default());
        let writer = writer.with_read_observer(diagnostics.clone());
        let selected = writer.read_selection()?;
        let root = selected.root();
        if root != &replay.root {
            return Err(MidgeError::WriteConflict(
                "cloud startup cut changed".into(),
            ));
        }
        if root.epoch != selected.writer_epoch()
            || root.active.is_some()
            || root.remote_ancestor.is_some()
        {
            return Err(MidgeError::Fenced(
                "foreign cloud recovery selection".into(),
            ));
        }
        if selected.has_pending_intents() {
            return Err(MidgeError::Fenced(
                "unsettled cloud publication at startup".into(),
            ));
        }
        // Validate the cut before transferring the sole append worker and
        // cloud writer to the runtime.
        let cloud_through = selected.wal_through();
        let ages = std::mem::take(&mut replay.sealed_segments);
        let recovered = selected_recovery(root, selected.catalog(), replay, cloud_through)?;
        diagnostics.attach(&cache.wal_counters());
        let syncs = cache.root_syncs();
        let recovered_intents = writer.recovered_intents();
        let private = cache.into_writer(memory.wal.clone())?;
        let owner = writer.into_cache_owner(memory.wal.clone(), timeout)?;
        let mut wal = WalState::with_cache(private, owner, syncs)?;
        wal.check_cloud_selection(&fs, &selected)?;
        let prefix = wal
            .selected
            .ok_or_else(|| MidgeError::Fenced("missing private WAL prefix".into()))?;
        let visible = recovered.wal.recovered_sequence;
        if prefix.writer_epoch != root.epoch
            || prefix.sequence_limit != root.sequence_limit
            || prefix.segment_id > root.segment_limit
            || prefix.through > root.sequence_limit
            || visible > prefix.through
        {
            return Err(MidgeError::Fenced(
                "cloud recovery outside the private WAL grant".into(),
            ));
        }
        // Only the verified remote tip proves cloud durability. Neither a
        // private suffix nor a sequence reservation extends that proof.
        wal.frontiers = crate::runtime::frontiers::WalFrontiers::recovered_at(visible);
        wal.frontiers.reset_cloud_for_recovery(cloud_through);
        let mut state =
            Self::assemble_selected(db_path, fs, wal, root.epoch, recovered, Some(memory))?;
        state.diagnostics = diagnostics;
        // Generic recovery initializes every non-empty family at segment one.
        // Rebase its flush counter on the verified chain after that reset.
        // The unused portion of a previous reservation is not WAL backlog.
        for (id, age) in ages {
            let family = state.column_families.get_mut(&id).ok_or_else(|| {
                MidgeError::Corruption("unknown family in recovered WAL history".into())
            })?;
            family.active_memtable_started_in_segment =
                prefix.segment_id.checked_sub(age).ok_or_else(|| {
                    MidgeError::Corruption("invalid recovered WAL segment count".into())
                })?;
        }
        state.install_cloud_views(selected, memory, &deadline)?;
        state.record_intent_replay(recovered_intents);
        Ok(state)
    }
}

impl RuntimeState {
    fn assemble_selected(
        db_path: &Path,
        fs: Arc<dyn Fs>,
        wal: WalState,
        epoch: u64,
        recovered: RecoveredStartup,
        pools: Option<&EngineMemory>,
    ) -> MidgeResult<Self> {
        let mut state = Self::assemble_recovery(
            db_path,
            RuntimePersistence::Durable,
            RecoveryPolicy::Strict,
            recovered,
            fs,
            cntryl_midge_durability::metadata::store::Publication::Selected,
            None,
        )?;
        state.wal = wal;
        state.writer_epoch = epoch;
        state.memory = pools.cloned();
        Ok(state)
    }

    /// Metadata shared by the whole runtime uses foreground space. Only
    /// standalone journal fixtures have a single pool for all operations.
    pub(crate) fn local_view_budget(&self) -> MidgeResult<ResourceBudget> {
        match &self.memory {
            Some(pools) => Ok(pools.foreground.clone()),
            None => self.wal.local_memory().cloned(),
        }
    }
}

fn selected_recovery(
    root: &Root,
    catalog: &Catalog,
    mut replay: RecoveredWal,
    cloud_through: u64,
) -> MidgeResult<RecoveredStartup> {
    let mut recovered_sequence = replay.through.max(cloud_through);
    let mut column_families = HashMap::new();
    for (family, name) in catalog.families() {
        recovered_sequence = recovered_sequence.max(catalog.family_frontier(family)?);
        let mut state = ColumnFamilyState::new(family, name.into());
        if let Some(recovered) = replay.memtables.remove(&family) {
            state.memtable = recovered;
        }
        column_families.insert(family, state);
    }
    if !replay.memtables.is_empty() {
        return Err(MidgeError::Corruption(
            "inactive family in selected replay".into(),
        ));
    }
    Ok(RecoveredStartup {
        opened_in_salvage_mode: false,
        // install_views reserves the projection and installs all
        // family frontiers and file metadata together before admission.
        manifest: super::Manifest::default(),
        // Selected intents belong to the catalog and have no independent
        // legacy intent log to replay or clear.
        intent_log: Vec::new(),
        wal: WalRecoveryState {
            column_families,
            recovered_sequence,
            history: WalHistory::in_memory(root.epoch),
            records_replayed: replay.stats.record_count,
            bytes_replayed: replay.stats.bytes,
            opened_in_salvage_mode: false,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;
    use cntryl_midge_durability::{
        metadata::{accounting::Origin, ManifestEdit},
        selection::wal::Transaction,
        wal::{encoding::TxnBatchRecord, WalOpKind},
    };

    #[test]
    fn should_keep_selected_views_when_asked_to_reload_standalone_metadata() -> MidgeResult<()> {
        // Arrange
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(2 * 1024 * 1024);
        let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
        let (mut journal, _) = local::open(Arc::new(device.fs()), [1; 16], &memory, timeout)?;
        let live = journal.create_family("events", [2; 16])?;
        drop(journal);
        let mut state = RuntimeState::try_from(LocalStartup {
            db_path: std::path::Path::new("selected"),
            fs: Arc::new(device.fs()),
            owner: [3; 16],
            memory: &memory,
            timeout,
        })?;
        let before = device.files();

        // Act
        let reload = state.reload_persisted_metadata();
        let save = state.clear_flush_publication_intent("unpublished.sst");

        // Assert
        assert!(matches!(reload, Err(MidgeError::Fenced(_))), "{reload:?}");
        assert!(matches!(save, Err(MidgeError::Fenced(_))), "{save:?}");
        assert!(state.manifest.is_selected());
        assert_eq!(
            state
                .manifest
                .get_column_family_by_name("events")
                .unwrap()
                .id,
            live
        );
        assert_eq!(before, device.files());
        Ok(())
    }

    #[test]
    fn should_recover_the_live_family_incarnation_when_the_latest_id_was_dropped() -> MidgeResult<()>
    {
        // Arrange
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(2 * 1024 * 1024);
        let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
        let (mut journal, _) = local::open(Arc::new(device.fs()), [1; 16], &memory, timeout)?;
        let live = journal.create_family("events", [2; 16])?;
        let dropped = journal.create_family("temporary", [3; 16])?;
        journal.drop_family(dropped, [4; 16])?;
        let txn = Transaction {
            id: 1,
            family: live,
            begin: 1,
            commit: 3,
        };
        let row = TxnBatchRecord {
            cf_id: live,
            op: WalOpKind::Put,
            key: bytes::Bytes::from_static(b"item"),
            value: Some(bytes::Bytes::from_static(b"value")),
            seq: 2,
            expiration: None,
            range_end: None,
        };
        journal.append(txn, [Ok([row])])?;
        let cut = journal.sync_group([5; 16])?.clone();
        drop(journal);
        device.power_loss_with(|_| 0);

        // Act
        let mut state = RuntimeState::try_from(LocalStartup {
            db_path: std::path::Path::new("selected"),
            fs: Arc::new(device.fs()),
            owner: [6; 16],
            memory: &memory,
            timeout,
        })?;
        state.begin_wal_epoch(state.writer_epoch)?;
        let before = device.files();
        let legacy = state.manifest_store.append_for(
            Origin::Administration,
            &ManifestEdit::CreateColumnFamily {
                id: dropped + 1,
                name: "foreign".into(),
                created_at: 1,
            },
        );

        // Assert
        assert_eq!(state.sequence, cut.sequence_limit);
        assert_eq!(state.applied_sequence, 3);
        assert_eq!(state.recovery_stats.wal_recovery_records_replayed, 1);
        assert_eq!(state.recovery_stats.wal_recovery_bytes_replayed, 9);
        assert_eq!(state.column_families.len(), 2);
        assert_eq!(state.manifest.next_cf_id()?, dropped + 1);
        assert_eq!(
            state
                .manifest
                .get_column_family_by_name("events")
                .unwrap()
                .id,
            live
        );
        assert_eq!(
            state.column_families[&live]
                .memtable
                .get_at_seq(b"item", 3)?,
            Some(b"value".to_vec())
        );
        assert!(matches!(legacy, Err(MidgeError::Fenced(_))));
        assert_eq!(before, device.files());
        drop(state);
        assert_eq!(memory.used(), 0);
        Ok(())
    }
}
