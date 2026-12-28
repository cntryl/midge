use super::*;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, RealFs};
use cntryl_midge_core::types::KeyState;
use cntryl_midge_durability::lease::{fs_leader_store::FsLeaderStore, LeaderStore, LeaseClock};
use cntryl_midge_durability::selection::{
    local::{self, Catalog, Journal, TableFactory},
    namespace::{Namespace, Roles},
    Genesis, Identity,
};
use cntryl_midge_table::sst::SstFactory;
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
    let mut writer = factory.create_for_compaction(pool.clone())?;
    let name = writer.output_name().unwrap();
    if through == 5 {
        writer.add_sorted_with_meta(b"a", Some(b"old"), 2, EntryType::Put, None)?;
        writer.add_sorted_with_meta(b"b", Some(b"hidden"), 3, EntryType::Put, None)?;
    } else {
        writer.add_sorted_with_meta(b"a", Some(b"new"), 6, EntryType::Put, Some(100))?;
        writer.add_range_tombstone(b"b", b"c", 7)?;
        writer.add_sorted_with_meta(b"c", Some(b"live"), 8, EntryType::Put, None)?;
    }
    writer.finish_to_path(Path::new(&name))?;
    let output = factory.verify_output(&name, pool.clone())?;
    journal.prepare_flush([id; 16], through, vec![output])?;
    journal.commit_intent([id; 16], [id + 1; 16])?;
    Ok(name)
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
fn should_recover_the_selected_v6_compaction_when_the_source_tables_are_retired() -> MidgeResult<()>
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
