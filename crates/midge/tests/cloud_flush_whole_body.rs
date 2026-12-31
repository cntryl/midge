//! Run the sustained whole-body upload fixture without parallel cloud tests.

#[path = "common/cloud_flush_fixture.rs"]
mod cloud_flush_fixture;

use cloud_flush_fixture::{selected_sst_names, value, MIB, PREFIX};
use cntryl_midge::{
    Engine, Goal, MemoryBudget, MidgeResult, OpenOptions, TransactionMode, WorkloadProfile,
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
            .background_compaction(false)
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
        tx.commit(WriteOptions::cloud_strict())?;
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
