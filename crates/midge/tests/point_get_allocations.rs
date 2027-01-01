//! A warm point read that no SST can answer costs no heap allocation: the
//! candidate files are collected inline.

use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use tempfile::TempDir;

/// Counts allocation events on the calling thread.
struct CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

fn count_one() {
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

// SAFETY: every operation delegates to `System` unchanged; the counter is a
// thread-local integer that never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_one();
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_one();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_one();
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn allocations<T>(run: impl FnOnce() -> T) -> (T, u64) {
    let before = ALLOCATIONS.with(Cell::get);
    let value = run();
    (value, ALLOCATIONS.with(Cell::get) - before)
}

const SST_COUNT: usize = 4;
const KEYS_PER_SST: usize = 2_000;

fn key(index: usize) -> Vec<u8> {
    format!("key:{index:08}").into_bytes()
}

/// Overlapping L0 files holding the even keys of one range, so an odd key is
/// inside every file's bounds and in none of them.
fn open_point_fixture(temp_dir: &TempDir) -> (Engine, cntryl_midge::ColumnFamilyHandle) {
    let engine = Engine::open(
        OpenOptions::local(temp_dir.path())
            .background_compaction_for_testing(false)
            .build()
            .expect("build local options"),
    )
    .expect("open local engine");
    let cf = engine
        .create_column_family("point-allocations")
        .expect("create column family");
    for sst in 0..SST_COUNT {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        for index in 0..KEYS_PER_SST {
            tx.put(key((index * SST_COUNT + sst) * 2), vec![b'v'; 32], None)
                .expect("put");
        }
        tx.commit(WriteOptions::buffered()).expect("commit");
        engine.flush_cf(&cf).expect("flush");
    }
    (engine, cf)
}

#[test]
fn should_not_allocate_when_a_warm_absent_key_misses_every_sst() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, cf) = open_point_fixture(&temp_dir);
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    let absent = key(1_001);
    assert_eq!(tx.get(&absent).expect("warm read"), None);

    // Act
    let (value, count) = allocations(|| tx.get(&absent));

    // Assert
    assert_eq!(value.expect("read"), None);
    assert_eq!(count, 0);
}

#[test]
fn should_not_allocate_per_key_when_a_warm_batch_misses_every_sst() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let (engine, cf) = open_point_fixture(&temp_dir);
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    let absent: Vec<_> = (0..128).map(|index| key(index * 62 + 1)).collect();
    let keys: Vec<&[u8]> = absent.iter().map(Vec::as_slice).collect();
    for batch in [&keys[..16], &keys[..]] {
        tx.batch_get(batch).expect("warm batch");
    }

    // Act
    let (few, few_allocations) = allocations(|| tx.batch_get(&keys[..16]));
    let (many, many_allocations) = allocations(|| tx.batch_get(&keys));

    // Assert
    assert!(few.expect("batch").iter().all(Option::is_none));
    assert!(many.expect("batch").iter().all(Option::is_none));
    assert!(
        many_allocations < few_allocations + 16,
        "{few_allocations} allocations for 16 keys, {many_allocations} for 128"
    );
}
