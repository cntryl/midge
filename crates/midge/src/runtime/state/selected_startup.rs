//! Assemble the local runtime directly from the verified WAL and family
//! catalog. Do not run ledger replay, directory repair or legacy cleanup.
use super::{
    recovery::RecoveredStartup, Arc, ColumnFamilyState, HashMap, LocalStartup, MidgeError,
    MidgeResult, RuntimePersistence, RuntimeState, WalRecoveryState, WalState,
};
use crate::runtime::memory::EngineMemory;
use crate::runtime::wal_history::WalHistory;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::{local, RecoveredWal};
use cntryl_midge_durability::RecoveryPolicy;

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
        let mut wal = WalState::try_from((journal, memory.clone()))?;
        let selected = Arc::new(wal.local_catalog()?.selected(timeout)?);
        if selected.root().owner != owner || !selected.belongs_to(&fs) {
            return Err(MidgeError::Fenced("foreign local journal".into()));
        }
        let epoch = selected.root().epoch;
        let recovered = local_recovery(&selected, replay)?;
        wal.frontiers =
            crate::runtime::frontiers::WalFrontiers::recovered_at(recovered.wal.recovered_sequence);
        let mut state = Self::assemble_recovery(
            db_path,
            RuntimePersistence::Durable,
            RecoveryPolicy::Strict,
            recovered,
            fs,
            11,
            None,
        )?;
        state.wal = wal;
        state.writer_epoch = epoch;
        state.memory = pools.cloned();
        let budget = state.local_view_budget()?;
        state.install_local_views(selected, &budget)?;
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

fn local_recovery(
    selected: &local::LocalSelection,
    mut replay: RecoveredWal,
) -> MidgeResult<RecoveredStartup> {
    // The new claim can rotate the WAL and reserve fresh IDs. It must
    // preserve the exact catalog against which replay filtered the rows.
    let root = selected.root();
    if replay.root.database != root.database
        || replay.root.manifest != root.manifest
        || replay.root.intents != root.intents
    {
        return Err(MidgeError::Fenced(
            "catalog changed after local replay".into(),
        ));
    }
    let mut recovered_sequence = replay.through;
    let mut column_families = HashMap::new();
    for (family, name) in selected.catalog().families() {
        recovered_sequence = recovered_sequence.max(selected.catalog().family_frontier(family)?);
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
        // install_local_views reserves the projection and installs all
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
