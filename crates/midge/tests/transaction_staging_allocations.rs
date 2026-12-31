//! What a transaction allocates while staging its writes. Counts are per
//! thread, so engine background threads do not disturb them.

use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

fn note() {
    // A thread that is being torn down still allocates; it is not measured.
    if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
    }
}

// SAFETY: every operation delegates to System unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note();
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn count_allocations(run: impl FnOnce()) -> u64 {
    ALLOCATIONS.set(0);
    COUNTING.set(true);
    run();
    COUNTING.set(false);
    ALLOCATIONS.get()
}

/// Keys and values with no spare capacity, so handing them over allocates
/// nothing.
fn rows(count: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..count)
        .map(|row| (row.to_be_bytes().to_vec(), vec![7; 100]))
        .collect()
}

#[test]
fn should_not_allocate_per_row_when_staging_a_write_only_transaction() {
    // Arrange
    const ROWS: u32 = 128;
    let engine = Engine::open(OpenOptions::in_memory().build().expect("options")).expect("engine");
    let cf = engine.get_column_family("default").expect("default family");
    let mut transaction = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin");
    let rows = rows(ROWS);

    // Act
    let allocations = count_allocations(|| {
        for (key, value) in rows {
            transaction.put(key, value, None).expect("stage put");
        }
    });

    // Assert: only the write set's own growth, about one doubling per power of
    // two (six here). An index built while staging costs two per row.
    assert!(
        allocations < u64::from(ROWS) / 4,
        "{allocations} allocations for {ROWS} rows"
    );
    transaction
        .commit(WriteOptions::best_effort())
        .expect("commit");
}
