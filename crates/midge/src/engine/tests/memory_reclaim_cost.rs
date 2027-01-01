//! What version cleanup costs the commits of an in-memory database.

use super::*;
use cntryl_midge_table::memtable::SkipListMemtable;

const KEYS: usize = 20_000;
const LATER_COMMITS: usize = 200;

fn commit_keys(engine: &Engine, from: usize, commits: usize, rows: usize) -> MidgeResult<()> {
    for commit in 0..commits {
        let mut write = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        for row in 0..rows {
            let key = format!("key-{:010}", from + commit * rows + row).into_bytes();
            write.put(key, b"value".to_vec(), None)?;
        }
        write.commit(WriteOptions::best_effort())?;
    }
    Ok(())
}

fn active_memtable(engine: &Engine) -> Arc<SkipListMemtable> {
    let (_, snapshot) = engine
        .runtime_handle
        .snapshot_cache
        .load_family(0)
        .expect("the default family has a snapshot");
    Arc::clone(&snapshot.memtable)
}

/// Commit more than the memory budget has left, although the pool holds it.
fn commit_oversized(engine: &Engine) -> MidgeResult<()> {
    let mut oversized = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    for part in 0..26 {
        let key = format!("oversized-{part}").into_bytes();
        oversized.put(key, vec![1; 10 * 1024 * 1024], None)?;
    }
    oversized.commit(WriteOptions::best_effort())?;
    Ok(())
}

#[test]
fn should_keep_commit_cost_when_an_oversized_write_was_refused_in_memory_mode() -> MidgeResult<()> {
    // Arrange: distinct keys, far below the memory budget.
    let options = OpenOptions::in_memory()
        .memory_budget(crate::MemoryBudget::Bytes(512 * 1024 * 1024))
        .with_memtable_size_limit(32 * 1024 * 1024)
        .memtable_flush_threshold_for_testing(32 * 1024 * 1024)
        .transaction_memory_pool_size_for_testing(300 * 1024 * 1024)
        .build()?;
    let engine = Engine::open(options)?;
    commit_keys(&engine, 0, 20, KEYS / 20)?;
    let table = active_memtable(&engine);
    let at_start = table.scan_nodes_visited();

    // Act: one transaction is refused, and the application adds new keys.
    let refused = commit_oversized(&engine);
    commit_keys(&engine, 1_000_000, LATER_COMMITS, 1)?;
    let after_refusal = table.scan_nodes_visited();
    // Now one key has an old version, which the refused write asked for.
    commit_keys(&engine, 0, 1, 1)?;
    commit_keys(&engine, 2_000_000, LATER_COMMITS, 1)?;
    let after_overwrite = table.scan_nodes_visited();

    // Assert: there was nothing to free, so no key was visited for it.
    assert!(
        matches!(refused, Err(MidgeError::ResourceLimit(_))),
        "{refused:?}"
    );
    assert_eq!(after_refusal, at_start, "nodes visited without need");
    // A walk before the overwrite is published and one after it, which frees
    // the old version. The other commits cost nothing.
    let walked = after_overwrite - after_refusal;
    assert!(
        (KEYS..3 * KEYS).contains(&walked),
        "{LATER_COMMITS} commits visited {walked} nodes to free one version"
    );
    Ok(())
}
