//! Actual recovery fixtures for the external watchdog's isolated child tests.

use bytes::Bytes;
use cntryl_midge_core::common::{time::SystemClock, MidgeError, MidgeResult, OperationDeadline};
#[cfg(any(test, feature = "cloud-common"))]
use cntryl_midge_durability::selection::table::VerifiedTable;
use cntryl_midge_durability::{
    selection::{
        remote::ControlStore,
        wal::{SegmentWriter, Transaction},
        Genesis,
    },
    wal::{encoding::TxnBatchRecord, WalOpKind},
};
use cntryl_midge_storage::{cloud::CloudStorage, filesystem::FileSystem, inventory::ObjectStore};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod backend;
#[cfg(any(test, feature = "cloud-common"))]
mod inventory;
use backend::{FixtureObservations, ObservedBackend};

const READ_WINDOW: usize = 64 * 1024;
const SEGMENT_EPOCH: u64 = 7;
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(5);

/// Fault policy owned by a fixture child, outside the supported public API.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryProgressFixtureMode {
    DelayedRanges,
    HeldFirstRange,
    MetadataInventory,
    HeldInventory,
}

/// Independent evidence returned only after the selected recovery path finishes.
#[doc(hidden)]
#[derive(Debug, Serialize)]
pub struct RecoveryProgressFixtureResult {
    pub expected_records: u64,
    pub verified_records: u64,
    pub mismatches: u64,
    pub max_sequence: u64,
    pub max_epoch: u64,
    pub completed_range_reads: u64,
    pub completed_range_bytes: u64,
    pub maximum_range_bytes: u64,
    pub replay_completed_range_reads: u64,
    pub local_wal_bytes: u64,
    pub staged_wal_count: u64,
    pub elapsed_ms: u64,
    pub expected_inventory_entries: u64,
    pub retained_inventory_entries: u64,
    pub completed_inventory_heads: u64,
    pub completed_inventory_size_validations: u64,
}

enum PreparedInput {
    Wal(Vec<TxnBatchRecord>),
    #[cfg(any(test, feature = "cloud-common"))]
    Inventory(PreparedInventory),
}

#[cfg(any(test, feature = "cloud-common"))]
struct PreparedInventory {
    files: Vec<VerifiedTable>,
    head_delay: Duration,
    persist_progress: bool,
}

/// Seed fixture input before the external watchdog begins observing recovery.
#[doc(hidden)]
pub struct PreparedRecoveryProgressFixture {
    root: PathBuf,
    mode: RecoveryProgressFixtureMode,
    observations: Arc<FixtureObservations>,
    remote: Arc<ObservedBackend>,
    input: PreparedInput,
    setup_elapsed: Duration,
}

/// Prepare actual startup inventory or catalog planner/replay input.
///
/// # Errors
///
/// Returns any setup, proof, or independent-evidence persistence error.
#[doc(hidden)]
pub fn prepare_recovery_progress_fixture(
    root: &Path,
    mode: RecoveryProgressFixtureMode,
    setup_delay: Duration,
) -> MidgeResult<PreparedRecoveryProgressFixture> {
    prepare_recovery_progress_fixture_with_inventory_count(
        root,
        mode,
        setup_delay,
        16,
        Duration::from_millis(250),
        true,
    )
}

/// Prepare an actual metadata-inventory recovery fixture with the requested
/// manifest size. Benchmark setup remains outside the measured recovery call.
#[doc(hidden)]
pub fn prepare_inventory_progress_fixture(
    root: &Path,
    inventory_entries: usize,
    head_delay: Duration,
) -> MidgeResult<PreparedRecoveryProgressFixture> {
    prepare_recovery_progress_fixture_with_inventory_count(
        root,
        RecoveryProgressFixtureMode::MetadataInventory,
        Duration::ZERO,
        inventory_entries,
        head_delay,
        false,
    )
}

fn prepare_recovery_progress_fixture_with_inventory_count(
    root: &Path,
    mode: RecoveryProgressFixtureMode,
    setup_delay: Duration,
    inventory_entries: usize,
    inventory_head_delay: Duration,
    persist_inventory_progress: bool,
) -> MidgeResult<PreparedRecoveryProgressFixture> {
    if matches!(
        mode,
        RecoveryProgressFixtureMode::MetadataInventory | RecoveryProgressFixtureMode::HeldInventory
    ) && inventory_entries == 0
    {
        return Err(MidgeError::InvalidArgument(
            "recovery inventory fixture requires at least one SST".into(),
        ));
    }
    let started = Instant::now();
    // Keep the regression delay in the component that actually seeds input.
    // Moving this component back under the watchdog must time out.
    std::thread::sleep(setup_delay);
    let local = root.join("local");
    std::fs::create_dir_all(local.join("wal"))?;
    if local_wal_state(&local)? != (0, 0) {
        return Err(MidgeError::InvalidArgument(
            "recovery fixture requires an empty local WAL directory".into(),
        ));
    }
    let observations = Arc::new(FixtureObservations::new(root, mode)?);
    let remote = Arc::new(ObservedBackend::new(
        root.join("cloud"),
        mode,
        Arc::clone(&observations),
    )?);
    let input = match mode {
        RecoveryProgressFixtureMode::MetadataInventory
        | RecoveryProgressFixtureMode::HeldInventory => {
            #[cfg(any(test, feature = "cloud-common"))]
            {
                let inventory = seed_inventory(root, inventory_entries)?;
                observations.set_expected_inventory(inventory.len())?;
                PreparedInput::Inventory(PreparedInventory {
                    files: inventory,
                    head_delay: inventory_head_delay,
                    persist_progress: persist_inventory_progress,
                })
            }
            #[cfg(not(any(test, feature = "cloud-common")))]
            {
                let _ = (inventory_head_delay, persist_inventory_progress);
                return Err(MidgeError::InvalidArgument(
                    "metadata inventory fixture requires cloud-common".into(),
                ));
            }
        }
        _ => {
            let wal = seed_wal(root)?;
            observations.set_expected_records(wal.len())?;
            PreparedInput::Wal(wal)
        }
    };
    Ok(PreparedRecoveryProgressFixture {
        root: root.to_path_buf(),
        mode,
        observations,
        remote,
        input,
        setup_elapsed: started.elapsed(),
    })
}

impl PreparedRecoveryProgressFixture {
    /// Return the mode whose input this fixture owns.
    #[must_use]
    pub const fn mode(&self) -> RecoveryProgressFixtureMode {
        self.mode
    }

    /// Return time spent inside actual fixture preparation.
    #[must_use]
    pub const fn setup_elapsed(&self) -> Duration {
        self.setup_elapsed
    }

    /// Execute recovery of the prepared input, with no fixture seeding.
    ///
    /// # Errors
    ///
    /// Returns any proof, replay, or independent-evidence persistence error.
    pub fn run(self) -> MidgeResult<RecoveryProgressFixtureResult> {
        let started = Instant::now();
        let local = self.root.join("local");
        match self.input {
            PreparedInput::Wal(wal) => {
                wal_fixture(&local, &self.observations, &wal, self.remote, started)
            }
            #[cfg(any(test, feature = "cloud-common"))]
            PreparedInput::Inventory(inventory) => inventory_fixture(
                &self.root,
                self.mode,
                &local,
                &self.observations,
                &inventory,
                started,
            ),
        }
    }
}

fn wal_fixture(
    local: &Path,
    observations: &Arc<FixtureObservations>,
    wal: &[TxnBatchRecord],
    remote: Arc<ObservedBackend>,
    started: Instant,
) -> MidgeResult<RecoveryProgressFixtureResult> {
    observations.set_phase("planner")?;
    let store = control(remote)?;
    let mut before_replay = None;
    let mut expected = wal.iter();
    let mut verified_records = 0_u64;
    let mut max_sequence = 0;
    let mut mismatches = 0_u64;
    // The first callback follows a complete verification of the selected
    // history. Only later range reads can count as replay evidence.
    let root = store.replay(&OperationDeadline::unbounded(), |txn, row| {
        if before_replay.is_none() {
            before_replay = Some(observations.snapshot().completed_range_reads);
            observations.set_phase("replay")?;
        }
        if expected.next() == Some(&row) && txn.begin + 1 == row.seq && txn.commit == row.seq + 1 {
            verified_records += 1;
        } else {
            mismatches += 1;
        }
        max_sequence = max_sequence.max(row.seq);
        Ok(())
    })?;
    observations.check_failure()?;
    let observed = observations.snapshot();
    let (local_wal_bytes, staged_wal_count) = local_wal_state(local)?;
    mismatches += observed.mismatches + u64::try_from(expected.len()).unwrap_or(u64::MAX);
    let before_replay =
        before_replay.ok_or_else(|| MidgeError::Internal("no selected rows replayed".into()))?;
    observations.set_phase("complete")?;
    Ok(RecoveryProgressFixtureResult {
        expected_records: observed.expected_records,
        verified_records,
        mismatches,
        max_sequence,
        max_epoch: root.epoch,
        completed_range_reads: observed.completed_range_reads,
        completed_range_bytes: observed.completed_range_bytes,
        maximum_range_bytes: observed.maximum_range_bytes,
        replay_completed_range_reads: observed.completed_range_reads.saturating_sub(before_replay),
        local_wal_bytes,
        staged_wal_count,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        expected_inventory_entries: 0,
        retained_inventory_entries: 0,
        completed_inventory_heads: 0,
        completed_inventory_size_validations: 0,
    })
}

#[cfg(any(test, feature = "cloud-common"))]
fn inventory_fixture(
    root: &Path,
    mode: RecoveryProgressFixtureMode,
    local: &Path,
    observations: &Arc<FixtureObservations>,
    inventory: &PreparedInventory,
    started: Instant,
) -> MidgeResult<RecoveryProgressFixtureResult> {
    let backend = inventory::InventoryCloudBackend::new(
        root.join("cloud"),
        mode,
        &inventory.files,
        Arc::clone(observations),
        inventory.head_delay,
        inventory.persist_progress,
    )?;
    let cloud = cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
        Arc::new(backend),
        String::new(),
        PROVIDER_TIMEOUT,
    );
    observations.set_phase("metadata_inventory")?;
    let deadline = OperationDeadline::unbounded();
    let io = cntryl_midge_storage::cloud::BlockingCloud::new(&cloud, &deadline);
    VerifiedTable::check_inventory(&io, &inventory.files)?;
    observations.check_failure()?;
    observations.record_retained_inventory(inventory.files.len())?;
    let observed = observations.snapshot();
    let (local_wal_bytes, staged_wal_count) = local_wal_state(local)?;
    let mismatches = observed.mismatches
        + u64::from(observed.completed_inventory_heads != observed.expected_inventory_entries)
        + u64::from(
            observed.completed_inventory_size_validations != observed.expected_inventory_entries,
        );
    observations.set_phase("complete")?;
    Ok(RecoveryProgressFixtureResult {
        expected_records: 0,
        verified_records: 0,
        mismatches,
        max_sequence: 0,
        max_epoch: 0,
        completed_range_reads: observed.completed_range_reads,
        completed_range_bytes: observed.completed_range_bytes,
        maximum_range_bytes: observed.maximum_range_bytes,
        replay_completed_range_reads: 0,
        local_wal_bytes,
        staged_wal_count,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        expected_inventory_entries: observed.expected_inventory_entries,
        retained_inventory_entries: observed.retained_inventory_entries,
        completed_inventory_heads: observed.completed_inventory_heads,
        completed_inventory_size_validations: observed.completed_inventory_size_validations,
    })
}

#[cfg(any(test, feature = "cloud-common"))]
fn seed_inventory(root: &Path, inventory_entries: usize) -> MidgeResult<Vec<VerifiedTable>> {
    use cntryl_midge_core::{
        codec::CompressionPolicy,
        common::resource_budget::ResourceBudget,
        io::{Fs, FsError, RealFs},
        types::EntryType,
    };
    use cntryl_midge_durability::selection::table::TableId;
    use cntryl_midge_table::sst::{
        read_memory::ReadMemory,
        v6::{Builder, Point},
    };
    let directory = root.join("cloud/sst");
    std::fs::create_dir_all(&directory)?;
    let source: Arc<dyn Fs> = Arc::new(RealFs::new(&directory).map_err(FsError::into_midge)?);
    let provider = Arc::new(FileSystem::new(root.join("cloud"))?);
    let cloud = Arc::new(CloudStorage::from_object_store(provider, PROVIDER_TIMEOUT));
    let memory = ReadMemory::from(ResourceBudget::new(1024 * 1024));
    let mut files = Vec::with_capacity(inventory_entries);
    for index in 1..=inventory_entries {
        let sequence = u64::try_from(index)
            .map_err(|_| MidgeError::InvalidArgument("inventory size exceeds u64".into()))?;
        let id = TableId {
            database: [1; 16],
            table: u128::from(sequence).to_be_bytes(),
            family: 0,
        };
        let mut bytes = Vec::new();
        Builder {
            table: id.table,
            family: id.family,
            page_bytes: READ_WINDOW,
            compression: CompressionPolicy::None,
        }
        .write(
            &mut bytes,
            [Point {
                key: b"inventory-key".to_vec(),
                value: Some(b"inventory-value".to_vec()),
                sequence,
                op_type: EntryType::Put,
                expiration: None,
            }],
            &[],
        )?;
        std::fs::write(directory.join(id.name()), bytes)?;
        let local = id.verify(source.as_ref(), memory.clone())?;
        files.push(local.bind_remote(
            source.clone(),
            cloud.clone(),
            &OperationDeadline::unbounded(),
            &memory,
        )?);
    }
    Ok(files)
}

fn control(store: Arc<dyn ObjectStore>) -> MidgeResult<ControlStore> {
    ControlStore::new(
        Arc::new(CloudStorage::from_object_store(store, PROVIDER_TIMEOUT)),
        [1; 16],
        Arc::new(SystemClock),
        Duration::from_mins(1),
        Duration::ZERO,
    )
}

fn seed_wal(root: &Path) -> MidgeResult<Vec<TxnBatchRecord>> {
    let store = control(Arc::new(FileSystem::new(root.join("cloud"))?))?;
    let deadline = OperationDeadline::unbounded();
    let genesis = Genesis {
        database: [1; 16],
        owner: [2; 16],
        epoch: SEGMENT_EPOCH,
        publication: [3; 16],
        sequence_limit: 1_000_000,
        segment_limit: 8,
    };
    let mut writer = store.initialize([4; 16], genesis, &deadline)?;
    let mut wal = SegmentWriter::start(Vec::new(), &store.read(&deadline)?, 1, None)?;
    let mut records = Vec::new();
    let mut begin = 1;
    while wal.prefix()?.end < 16 * READ_WINDOW as u64 {
        let txn = Transaction {
            id: begin,
            family: 0,
            begin,
            commit: begin + 2,
        };
        let seq = begin + 1;
        let row = TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: Bytes::from(format!("key-{seq:08}")),
            value: Some(Bytes::from(seq.to_le_bytes().repeat(16))),
            seq,
            expiration: None,
            range_end: None,
        };
        wal.append(txn, [Ok(std::slice::from_ref(&row))])?;
        records.push(row);
        begin += 3;
    }
    let (body, prefix, _) = wal.seal()?;
    let staged = writer
        .upload_plan()?
        .stage(&body, prefix, None, &deadline)?;
    writer.publish_wal([5; 16], &staged, &deadline)?;
    writer.release(&deadline)?;
    Ok(records)
}

/// The read-only recovery walk must leave the caller's private files untouched.
fn local_wal_state(local: &Path) -> MidgeResult<(u64, u64)> {
    let mut bytes = 0_u64;
    let mut files = 0_u64;
    for entry in std::fs::read_dir(local)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            let (child_bytes, child_files) = local_wal_state(&entry.path())?;
            bytes = bytes.saturating_add(child_bytes);
            files = files.saturating_add(child_files);
        } else {
            files += 1;
            bytes = bytes.saturating_add(metadata.len());
        }
    }
    Ok((bytes, files))
}
