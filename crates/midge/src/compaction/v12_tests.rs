use super::*;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, RealFs};
use cntryl_midge_core::types::KeyState;
use cntryl_midge_durability::lease::{fs_leader_store::FsLeaderStore, LeaderStore, LeaseClock};
use cntryl_midge_durability::selection::{
    local::{self, Catalog, Journal, TableFactory},
    namespace::{Namespace, Roles},
    wal::Transaction,
    Genesis, Identity,
};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};
use cntryl_midge_table::{memtable::SkipListMemtable, sst::SstFactory};
use std::sync::Arc;

const DB: Identity = [1; 16];

fn start(fs: Arc<dyn Fs>) -> MidgeResult<Journal> {
    let claim = Namespace::new(DB, [2; 16], Roles::ALL)?.claim_local(fs.as_ref())?;
    let lease = Arc::new(FsLeaderStore::new(fs.clone(), LeaseClock::default()));
    let owner = [3; 16];
    let epoch = lease.acquire_leadership(&hex::encode(owner)).unwrap().epoch;
    Journal::initialize(
        fs,
        lease,
        claim,
        Genesis {
            database: DB,
            owner,
            epoch,
            publication: [4; 16],
            sequence_limit: 64,
            segment_limit: 4,
        },
    )
}

fn flush(
    journal: &mut Journal,
    pool: &ResourceBudget,
    id: u8,
    through: u64,
) -> MidgeResult<String> {
    let factory = TableFactory::new(journal, 0, 4096, CompressionPolicy::None)?;
    let source = SkipListMemtable::new();
    if through == 5 {
        source.put_with_seq(b"a".to_vec(), b"old".to_vec(), 2, None)?;
        source.put_with_seq(b"b".to_vec(), b"hidden".to_vec(), 3, None)?;
    } else {
        source.put_with_seq(b"a".to_vec(), b"new".to_vec(), 6, Some(100))?;
        source.delete_range_with_seq(b"b", b"c", 7)?;
        source.put_with_seq(b"c".to_vec(), b"live".to_vec(), 8, None)?;
    }
    let output = factory.flush(&source, through, pool)?;
    let name = output.id().name();
    journal.prepare_flush([id; 16], output)?;
    journal.commit_intent([id; 16], [id + 1; 16])?;
    Ok(name)
}

#[test]
fn should_recover_shadowed_rows_from_a_frozen_flush_after_wal_retirement() -> MidgeResult<()> {
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;

    // Arrange
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let mut journal = start(fs.clone())?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: 5,
    };
    let put = |seq, value: &'static [u8], expiration| TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: bytes::Bytes::from_static(b"key"),
        value: Some(bytes::Bytes::from_static(value)),
        seq,
        expiration,
        range_end: None,
    };
    let deletion = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::DeleteRange,
        key: bytes::Bytes::from_static(b"a"),
        value: None,
        seq: 4,
        expiration: None,
        range_end: Some(bytes::Bytes::from_static(b"z")),
    };
    journal.append(
        txn,
        [Ok([
            put(2, b"old", None),
            put(3, b"new", Some(100)),
            deletion,
        ])],
    )?;
    journal.rotate([5; 16])?;
    let frozen = local::recover_memtables(fs.as_ref(), DB, &memory)?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let flush = factory.flush(&frozen.memtables[&0], txn.commit, &memory)?;

    // Act
    journal.prepare_flush([6; 16], flush)?;
    journal.commit_intent([6; 16], [7; 16])?;
    let retired = journal.retire_covered([8; 16])?;
    drop(journal);
    drop(frozen);
    device.power_loss_with(|d| d.options - 1);
    let restarted = device.fs();
    let recovered = local::recover_memtables(&restarted, DB, &memory)?;
    let catalog = Catalog::read(&restarted, &recovered.root)?;
    let (_, table) = catalog.tables().next().unwrap();
    let reader = table.open_local(&restarted, memory.clone().into())?;

    // Assert
    assert_eq!(retired, 1);
    assert!(recovered.memtables.is_empty());
    assert!(
        matches!(reader.get(b"key", 2, 100)?, KeyState::Value(v, 2, None, _) if v.as_ref() == b"old")
    );
    assert!(
        matches!(reader.get(b"key", 3, 99)?, KeyState::Value(v, 3, Some(100), _) if v.as_ref() == b"new")
    );
    assert_eq!(reader.get(b"key", 3, 100)?, KeyState::Tombstone(3));
    assert_eq!(reader.get(b"key", 5, 99)?, KeyState::Tombstone(4));
    drop(reader);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_leave_the_selection_intact_when_an_input_is_replaced_before_compaction() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let mut journal = start(fs.clone())?;
    let pool = ResourceBudget::new(8 * 1024 * 1024);
    let name = flush(&mut journal, &pool, 5, 5)?;
    let mut plan = CompactionPlan::new(0, 0, 1);
    plan.add_test_source(&name);
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let before = local::read(fs.as_ref(), DB)?;
    let path = directory.path().join(name);
    let mut bytes = std::fs::read(&path)?;
    bytes[32] ^= 1;
    std::fs::write(path, bytes)?;

    // Act
    let result = execute_compaction(&plan, &factory, Path::new(""), None);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(local::read(fs.as_ref(), DB)?, before);
    assert_eq!(pool.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_output_before_creating_a_file_when_the_pool_cannot_admit_the_writer(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let journal = start(fs.clone())?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let pool = ResourceBudget::new(64 * 1024);
    let before = std::fs::read_dir(directory.path())?.count();

    // Act
    let result = factory.create_for_compaction(pool.clone());

    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(std::fs::read_dir(directory.path())?.count(), before);
    assert_eq!(pool.used(), 0);
    Ok(())
}

#[test]
fn should_recover_the_selected_v12_compaction_when_the_source_tables_are_retired() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let mut journal = start(fs.clone())?;
    let pool = ResourceBudget::new(8 * 1024 * 1024);
    let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(5);
    plan.add_test_source(flush(&mut journal, &pool, 5, 5)?);
    plan.add_test_source(flush(&mut journal, &pool, 7, 9)?);
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let before = Catalog::read(fs.as_ref(), &local::read(fs.as_ref(), DB)?)?;
    let inputs = before
        .tables()
        .map(|(_, table)| table.id().table)
        .collect::<Vec<_>>();

    // Act
    let names = execute_compaction(&plan, &factory, Path::new(""), None)?;
    let outputs = names
        .iter()
        .map(|name| factory.verify_output(name, pool.clone()))
        .collect::<MidgeResult<Vec<_>>>()?;
    journal.prepare_compaction([9; 16], inputs.clone(), 1, outputs)?;
    journal.commit_intent([9; 16], [10; 16])?;
    drop(journal);
    let recovered = local::replay(fs.as_ref(), DB, |_, _| panic!("uncovered record"))?;
    let catalog = Catalog::read(fs.as_ref(), &recovered)?;

    // Assert
    assert_eq!(names.len(), 1);
    assert!(inputs.iter().all(|id| catalog.retired(*id)));
    let (level, table) = catalog.tables().next().unwrap();
    assert_eq!(level, 1);
    assert_eq!(table.id().name(), names[0]);
    let reader = table.open_local(fs.as_ref(), pool.clone().into())?;
    assert!(
        matches!(reader.get(b"a", 9, 99)?, KeyState::Value(v, 6, Some(100), _) if v.as_ref() == b"new")
    );
    assert_eq!(reader.get(b"a", 9, 100)?, KeyState::Tombstone(6));
    assert_eq!(reader.get(b"b", 9, 99)?, KeyState::Tombstone(7));
    assert!(
        matches!(reader.get(b"c", 9, 99)?, KeyState::Value(v, 8, None, _) if v.as_ref() == b"live")
    );
    drop(reader);
    assert_eq!(pool.used(), 0);
    Ok(())
}

fn assert_v12_range_fragments(
    fs: &dyn Fs,
    catalog: &Catalog,
    budget: &ResourceBudget,
) -> MidgeResult<()> {
    let mut fragments = Vec::new();
    for (_, output) in catalog.tables() {
        let reader = output.open_local(fs, budget.clone().into())?;
        let previous = fragments.len();
        reader.visit_ranges(false, |range| {
            fragments.push(range.clone());
            Ok(true)
        })?;
        assert!(fragments.len() <= previous + 1);
    }
    fragments.sort_by(|a, b| a.start.cmp(&b.start));
    assert!(fragments.len() >= 3);
    assert_eq!(fragments.first().unwrap().start, b"k08");
    assert_eq!(fragments.last().unwrap().end, b"k88");
    assert!(fragments
        .iter()
        .all(|range| range.seq == 5 && range.start < range.end));
    assert!(fragments
        .windows(2)
        .all(|pair| pair[0].end == pair[1].start));
    Ok(())
}

#[test]
fn should_preserve_v12_snapshot_visibility_when_a_range_crosses_multiple_output_cuts(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let mut journal = start(fs.clone())?;
    let setup = ResourceBudget::new(8 * 1024 * 1024);
    let source = SkipListMemtable::new();
    for index in 0_u8..96 {
        let key = format!("k{index:02}").into_bytes();
        if (8..88).contains(&index) && index % 4 == 1 {
            // Interleave newer live points through the deleted span.
            source.put_with_seq(key, vec![index; 32], 6, None)?;
        } else {
            source.put_with_seq(key.clone(), b"older".to_vec(), 1, None)?;
            source.put_with_seq(key, vec![index; 32], 3, None)?;
        }
    }
    source.delete_range_with_seq(b"k08", b"k88", 5)?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let frozen = factory.flush(&source, 6, &setup)?;
    let input = frozen.id();
    journal.prepare_flush([20; 16], frozen)?;
    journal.commit_intent([20; 16], [21; 16])?;
    let before = Catalog::read(fs.as_ref(), &local::read(fs.as_ref(), DB)?)?;
    let (_, table) = before.tables().next().unwrap();
    let original = table.open_local(fs.as_ref(), setup.clone().into())?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let mut plan = CompactionPlan::new(0, 0, 1)
        .with_output_seq(6)
        .with_snapshot_horizon(Some(3))
        .with_tombstone_gc_eligibility(true, true);
    plan.compaction_memory_limit = 1024 * 1024;
    plan.target_sst_size = 1024;
    plan.add_test_source(input.name());
    let budget = ResourceBudget::new(plan.compaction_memory_limit);

    // Act
    let names = execute_compaction_at_target(
        &plan,
        CompactionResources {
            target_sst_size: plan.target_sst_size,
            source_fan_in: LeveledCompactionConfig::default().max_compaction_input_files,
            budget: budget.clone(),
            grandparent_overlap_rolls: None,
        },
        &factory,
        Path::new(""),
        None,
        None,
        CompactionStaging::default(),
    )?;
    let peak = budget.peak();
    let outputs = names
        .iter()
        .map(|name| factory.verify_output(name, budget.clone()))
        .collect::<MidgeResult<Vec<_>>>()?;
    journal.prepare_compaction([22; 16], vec![input.table], 1, outputs)?;
    journal.commit_intent([22; 16], [23; 16])?;
    drop(journal);
    let recovered = local::recover_memtables(fs.as_ref(), DB, &budget)?;
    let catalog = Catalog::read(fs.as_ref(), &recovered.root)?;
    let view = crate::runtime::ReadSnapshot::from_selected_local(
        fs.clone(),
        &recovered,
        &catalog,
        0,
        0,
        &budget,
    )?;

    // Assert
    assert!(peak > 0 && peak <= budget.limit());
    assert!(catalog.retired(input.table));
    assert_eq!(view.pinned_sst_names().len(), names.len());
    assert_v12_range_fragments(fs.as_ref(), &catalog, &budget)?;
    for sequence in [3, 5, 6] {
        let mut expected = Vec::new();
        for index in 0..96 {
            let key = format!("k{index:02}").into_bytes();
            let value = match original.get(&key, sequence, 0)? {
                KeyState::Value(bytes, ..) => Some(bytes.to_vec()),
                KeyState::Absent | KeyState::Tombstone(_) => None,
            };
            assert_eq!(
                view.get(&key, sequence)?,
                value,
                "k{index:02} at {sequence}"
            );
            if let Some(value) = value {
                expected.push((key, value));
            }
        }
        assert_eq!(view.range_scan(b"", b"", sequence)?, expected);
    }
    drop(view);
    drop(recovered);
    drop(original);
    assert_eq!(budget.used(), 0);
    assert_eq!(setup.used(), 0);
    Ok(())
}

#[test]
fn should_compact_twenty_thousand_v12_ranges_with_one_mib() -> MidgeResult<()> {
    // Arrange: the input is larger than the entire compaction pool. Leave
    // the output target at its default so the writer must account for ranges.
    const RANGES: u32 = 20_000;
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let mut journal = start(fs.clone())?;
    let write_pool = ResourceBudget::new(64 * 1024 * 1024);
    let source = SkipListMemtable::new();
    source.put_with_seq(b"live".to_vec(), b"value".to_vec(), 1, None)?;
    for index in 0..RANGES {
        let start = format!("range/{index:05}/a");
        let covered = format!("range/{index:05}/m");
        let end = format!("range/{index:05}/z");
        source.delete_range_with_seq(start.as_bytes(), end.as_bytes(), 5)?;
        source.put_with_seq(covered.into_bytes(), b"covered".to_vec(), 4, None)?;
    }
    let table_factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let output = table_factory.flush(&source, 5, &write_pool)?;
    let name = output.id().name();
    journal.prepare_flush([30; 16], output)?;
    journal.commit_intent([30; 16], [31; 16])?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(5);
    plan.compaction_memory_limit = 1024 * 1024;
    plan.add_test_source(name);
    let budget = ResourceBudget::new(plan.compaction_memory_limit);

    // Act
    let names = execute_compaction_at_target(
        &plan,
        CompactionResources {
            target_sst_size: plan.target_sst_size,
            source_fan_in: LeveledCompactionConfig::default().max_compaction_input_files,
            budget: budget.clone(),
            grandparent_overlap_rolls: None,
        },
        &factory,
        Path::new(""),
        None,
        None,
        CompactionStaging::default(),
    )?;

    // Assert: across partition cuts, fragments must exactly cover each
    // original half-open interval, with no gaps, overlaps or duplicates.
    assert!(names.len() > 1);
    assert!(budget.peak() > 0 && budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    let mut ranges = 0;
    let mut next = b"range/00000/a".to_vec();
    let mut points = 0;
    for name in names {
        let table = factory.verify_output(&name, budget.clone())?;
        let reader = table.open_local(fs.as_ref(), budget.clone().into())?;
        reader.verify_with(
            |key, state| {
                if points == 0 {
                    assert_eq!(key, b"live");
                    assert!(
                        matches!(state, KeyState::Value(v, 1, None, _) if v.as_ref() == b"value")
                    );
                } else {
                    assert_eq!(key, format!("range/{:05}/m", points - 1).as_bytes());
                    assert!(
                        matches!(state, KeyState::Value(v, 4, None, _) if v.as_ref() == b"covered")
                    );
                }
                points += 1;
                Ok(())
            },
            |range| {
                assert_eq!(range.seq, 5);
                assert_eq!(range.start, next);
                let end = format!("range/{ranges:05}/z");
                assert!(range.end.as_slice() <= end.as_bytes());
                if range.end == end.as_bytes() {
                    ranges += 1;
                    next = format!("range/{ranges:05}/a").into_bytes();
                } else {
                    next.clone_from(&range.end);
                }
                Ok(())
            },
        )?;
    }
    assert_eq!(points, RANGES + 1);
    assert_eq!(ranges, RANGES);
    assert_eq!(next, b"range/20000/a");
    assert_eq!(budget.used(), 0);
    assert_eq!(write_pool.used(), 0);
    Ok(())
}
