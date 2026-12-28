use super::super::{create_edit, drop_edit, execute_within, LOCAL_DDL_PREPARE_FILE};
use super::{
    Arc, CatalogEdit, ManifestEdit, MidgeError, MidgeResult, OperationDeadline, RuntimeState,
};
use crate::runtime::{snapshot_cache::SnapshotCache, state::LocalStartup};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT},
    simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
};
use cntryl_midge_durability::{
    metadata::{files, FamilyFrontier},
    selection::local::TableFactory,
};
use cntryl_midge_table::memtable::SkipListMemtable;

fn open(device: &CrashDevice, memory: &ResourceBudget, owner: u8) -> MidgeResult<RuntimeState> {
    RuntimeState::try_from(LocalStartup {
        db_path: std::path::Path::new("selected"),
        fs: Arc::new(device.fs()),
        owner: [owner; 16],
        memory,
        timeout: TIMEOUT,
    })
}

fn execute(state: &mut RuntimeState, edit: &ManifestEdit) -> MidgeResult<()> {
    execute_within(
        state,
        None,
        edit,
        None,
        &OperationDeadline::from_budget(TIMEOUT),
    )
}

fn create(state: &mut RuntimeState, name: &str) -> MidgeResult<u32> {
    let edit = create_edit(state, name)?;
    execute(state, &edit)?;
    Ok(state.manifest.get_column_family_by_name(name).unwrap().id)
}

#[test]
fn should_reopen_a_new_family_incarnation_when_the_prior_id_was_dropped() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let mut state = open(&device, &memory, 1)?;
    let old = create(&mut state, "events")?;
    state.column_families[&old]
        .memtable
        .put_with_seq(b"k".to_vec(), b"old".to_vec(), 1, None)?;
    state.applied_sequence = 2;
    state.sequence = 2;
    let cache = SnapshotCache::new();
    cache.publish_from_state(&state, old, None);
    let (through, pinned) = cache.load_family(old).unwrap();
    let safe = drop_edit(&state, old, false);
    let discard = drop_edit(&state, old, true)?;

    // Act
    execute(&mut state, &discard)?;
    cache.retain_families(|id| state.column_families.contains_key(&id));
    let fresh = create(&mut state, "events")?;
    cache.publish_from_state(&state, fresh, None);
    let (_, empty) = cache.load_family(fresh).unwrap();
    let last = create(&mut state, "abandoned")?;
    let remove = drop_edit(&state, last, false)?;
    execute(&mut state, &remove)?;
    let old_value = pinned.get(b"k", through)?;
    drop(state);
    device.power_loss_with(|_| 0);
    let mut reopened = open(&device, &memory, 2)?;
    let next = create(&mut reopened, "abandoned")?;

    // Assert
    assert!(matches!(safe, Err(MidgeError::UnflushedDataPresent { .. })));
    assert_eq!(old_value, Some(b"old".to_vec()));
    assert!(cache.load_family(old).is_none());
    assert_eq!(empty.get(b"k", through)?, None);
    assert!(fresh > old && next > last);
    assert_eq!(
        reopened
            .manifest
            .get_column_family_by_name("events")
            .unwrap()
            .id,
        fresh
    );
    assert_eq!(
        reopened.manifest.flush_frontiers().get(old)?,
        FamilyFrontier::Dropped
    );
    assert!(!reopened.column_families.contains_key(&old));
    for path in [
        files::JOURNAL,
        files::MANIFEST,
        files::MANIFEST_SNAPSHOT,
        files::INTENT_LOG,
        LOCAL_DDL_PREPARE_FILE,
    ] {
        assert!(!device.files().contains_key(path));
    }
    Ok(())
}

#[test]
fn should_fence_local_ddl_when_readback_fails_after_a_committed_change() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let mut state = open(&device, &memory, 1)?;
    let handle = state.wal.local_catalog()?.clone();
    let initial = handle.selected(TIMEOUT)?;
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"k".to_vec(), b"v".to_vec(), 1, None)?;
    let factory = TableFactory::from_selection(&initial, 0, 4096, CompressionPolicy::None)?;
    let table = factory.flush(&source, 2, &memory)?.id();
    let prepare = CatalogEdit::PrepareFlush {
        source,
        table,
        through: 2,
    };
    handle.publish(initial.root(), [10; 16], prepare, TIMEOUT)?;
    let pending = handle.selected(TIMEOUT)?;
    handle.publish(
        pending.root(),
        [11; 16],
        CatalogEdit::CommitIntent([10; 16]),
        TIMEOUT,
    )?;
    state.applied_sequence = 2;
    state.install_local_views(Arc::new(handle.selected(TIMEOUT)?), &memory)?;
    let prior = state.manifest.read_view_for(0);
    let edit = create_edit(&state, "committed")?;
    // The unchanged small table is read once on selection before the edit,
    // then again to construct the worker's new verified catalog.
    let fault = device.inject(Fault {
        op: FaultOp::Read,
        path: table.name(),
        nth: 2,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = execute(&mut state, &edit);
    let retry = execute(&mut state, &edit);

    // Assert
    assert!(device.fired(fault));
    assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
    assert!(matches!(retry, Err(MidgeError::Fenced(_))));
    assert!(state.take_ddl_authority_ambiguous());
    assert!(state
        .manifest
        .get_column_family_by_name("committed")
        .is_none());
    assert_eq!(state.column_families.len(), 1);
    assert!(Arc::ptr_eq(&prior, &state.manifest.read_view_for(0)));
    drop(state);
    device.power_loss_with(|_| 0);
    let reopened = open(&device, &memory, 2)?;
    assert_eq!(
        reopened
            .manifest
            .get_column_family_by_name("committed")
            .unwrap()
            .id,
        1
    );
    assert!(reopened.column_families.contains_key(&1));
    Ok(())
}
