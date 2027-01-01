//! Run the sustained whole-body upload fixture without parallel cloud tests.

#[path = "common/cloud_flush_fixture.rs"]
mod cloud_flush_fixture;

use cloud_flush_fixture::{selected_sst_names, value, MIB, PREFIX};
use cntryl_midge::{
    Engine, Goal, MemoryBudget, MidgeResult, OpenOptions, Query, TransactionMode, WorkloadProfile,
    WriteOptions,
};
use std::time::Duration;

#[test]
fn should_publish_bounded_ssts_when_default_cloud_memtables_outgrow_whole_body_uploads(
) -> MidgeResult<()> {
    // Arrange
    const ROW: usize = MIB / 2;
    const MEMORY: usize = 256 * MIB;
    const BATCH: u32 = 16;
    let cache = tempfile::tempdir()?;
    // Use the filesystem provider here. The in-memory fault simulator hashes
    // the entire WAL object on every ranged read.
    let options = || {
        OpenOptions::cloud_simulated(cache.path(), "bucket", PREFIX)
            .memory_budget(MemoryBudget::Bytes(MEMORY))
            .goal(Goal::Throughput)
            .workload(WorkloadProfile::WriteHeavy)
            .background_compaction_for_testing(false)
            .build()
    };
    let opts = options()?;
    let rows = u32::try_from((opts.memtable_size_limit() * 2).div_ceil(ROW)).unwrap();
    let mut engine = Engine::open(opts)?;
    let family = engine.get_column_family("default").expect("default family");

    // Act
    // Batches exercise the default automatic freeze under sustained admission.
    for first in (0..rows).step_by(BATCH as usize) {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for index in first..(first + BATCH).min(rows) {
            tx.put(index.to_be_bytes().to_vec(), value(index, ROW), None)?;
        }
        tx.commit(WriteOptions::strict())?;
    }
    engine.flush_cf(&family)?;

    // Assert
    let names = selected_sst_names(&engine);
    assert!(
        names.len() >= 4,
        "expected multiple partitions per freeze: {names:?}"
    );
    for name in names {
        let bytes = std::fs::metadata(cache.path().join("cloud_store/sst").join(&name))?.len();
        assert!(bytes * 3 <= (MEMORY / 4) as u64, "{name}: {bytes} bytes");
    }
    engine.shutdown(Duration::from_secs(30))?;
    drop(engine);
    std::fs::remove_dir_all(cache.path().join("cache"))?;
    let reopened = Engine::open(options()?)?;
    let family = reopened
        .get_column_family("default")
        .expect("default family");
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for index in 0..rows {
        assert_eq!(
            read.get(&index.to_be_bytes())?.as_deref(),
            Some(value(index, ROW).as_slice())
        );
    }
    Ok(())
}

#[test]
fn should_keep_every_row_for_an_open_reader_when_a_cloud_flush_writes_several_tables(
) -> MidgeResult<()> {
    // Arrange: enough rows for one flush to write more than one table.
    const ROW: usize = MIB / 2;
    let cache = tempfile::tempdir()?;
    let options = OpenOptions::cloud_simulated(cache.path(), "bucket", PREFIX)
        .memory_budget(MemoryBudget::Bytes(256 * MIB))
        .goal(Goal::Throughput)
        .workload(WorkloadProfile::WriteHeavy)
        .background_compaction_for_testing(false)
        .build()?;
    let rows = u32::try_from((options.memtable_size_limit() * 2).div_ceil(ROW)).unwrap();
    let engine = Engine::open(options)?;
    let family = engine.get_column_family("default").expect("default family");
    for first in (0..rows).step_by(16) {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for index in first..(first + 16).min(rows) {
            tx.put(index.to_be_bytes().to_vec(), value(index, ROW), None)?;
        }
        tx.commit(WriteOptions::strict())?;
    }
    let before = selected_sst_names(&engine).len();
    let reader = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;

    // Act
    engine.flush_cf(&family)?;

    // Assert
    assert!(
        selected_sst_names(&engine).len() > before + 1,
        "one table only"
    );
    let missing: Vec<u32> = (0..rows)
        .filter(|index| !matches!(reader.get(&index.to_be_bytes()), Ok(Some(_))))
        .collect();
    assert_eq!(missing, Vec::<u32>::new());
    assert_eq!(reader.count_scan(&Query::new())?, u64::from(rows));
    Ok(())
}
