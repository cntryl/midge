//! What a transaction allocates while staging and committing its writes.
//! Staging runs on the calling thread and is counted there. A commit runs on
//! engine threads too, so its bytes are counted process-wide, one test at a
//! time, and the quietest commit is taken: other work can only add to it.

use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

static COUNTING_BYTES: AtomicBool = AtomicBool::new(false);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static ONE_TEST_AT_A_TIME: Mutex<()> = Mutex::new(());

fn note(bytes: usize) {
    if COUNTING_BYTES.load(Ordering::Relaxed) {
        ALLOCATED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }
    // A thread that is being torn down still allocates; it is not measured.
    if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
    }
}

// SAFETY: every operation delegates to System unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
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
    let _alone = ONE_TEST_AT_A_TIME
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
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

/// Rows whose values the WAL does not compress, so its frame is as large as
/// the payload.
fn raw_rows(commit: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..128_u64)
        .map(|row| {
            let mut state = (commit << 20 | row << 1) | 1;
            let value = (0..1000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                })
                .collect();
            (format!("{commit:08}{row:04}").into_bytes(), value)
        })
        .collect()
}

#[test]
fn should_allocate_under_twice_the_payload_when_committing_a_buffered_batch() {
    // Arrange: the first commits size what later ones reuse.
    let _alone = ONE_TEST_AT_A_TIME
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::local(directory.path())
        .with_memtable_size_limit(64 << 20)
        .memtable_flush_threshold_for_testing(64 << 20)
        .build()
        .expect("options");
    let engine = Engine::open(options).expect("engine");
    let cf = engine.get_column_family("default").expect("default family");
    let mut payload = 0;
    let mut quietest = u64::MAX;

    // Act
    for commit in 0..8 {
        let rows = raw_rows(commit);
        payload = rows.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum();
        let mut transaction = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin");
        for (key, value) in rows {
            transaction.put(key, value, None).expect("stage put");
        }
        ALLOCATED_BYTES.store(0, Ordering::Relaxed);
        COUNTING_BYTES.store(true, Ordering::SeqCst);
        transaction
            .commit(WriteOptions::buffered())
            .expect("commit");
        COUNTING_BYTES.store(false, Ordering::SeqCst);
        if commit >= 3 {
            quietest = quietest.min(ALLOCATED_BYTES.load(Ordering::Relaxed));
        }
    }

    // Assert: twice the payload leaves room for the memtable rows and the
    // commit's own bookkeeping, but not for a second copy of the frame.
    println!("committing {payload} bytes allocated {quietest}");
    assert!(
        quietest < 2 * payload,
        "committing {payload} bytes allocated {quietest}"
    );
}
