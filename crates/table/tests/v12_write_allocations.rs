//! Flush and compaction reuse their row buffers: walking a frozen memtable,
//! writing a table and verifying it cost allocations per page, not per row.

use bytes::Bytes;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsResult, ReadFile};
use cntryl_midge_core::types::EntryType;
use cntryl_midge_table::memtable::SkipListMemtable;
use cntryl_midge_table::sst::v12::{Builder, Reader};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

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

struct Object(Vec<u8>);

impl ReadFile for Object {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        let start = usize::try_from(offset).expect("offset");
        let end = start + usize::try_from(len).expect("length");
        Ok(Bytes::copy_from_slice(&self.0[start..end]))
    }

    fn len(&self) -> FsResult<u64> {
        Ok(self.0.len() as u64)
    }
}

fn key(index: usize) -> Vec<u8> {
    format!("key-{index:010}").into_bytes()
}

/// Allocations to write `rows` ascending rows and to verify the result.
fn write_and_verify(rows: usize) -> (u64, u64) {
    let keys: Vec<_> = (0..rows).map(key).collect();
    let budget = ResourceBudget::new(1 << 30);
    let builder = Builder {
        table: [1; 16],
        family: 0,
        page_bytes: 64 * 1024,
        compression: CompressionPolicy::None,
    };
    let mut bytes = Vec::with_capacity(rows * 200);
    let ((), written) = allocations(|| {
        let mut stream = builder.stream(&mut bytes, &budget).expect("stream");
        for key in &keys {
            stream
                .push_borrowed(key, Some(&[7; 100]), 1, EntryType::Put, None)
                .expect("push");
        }
        stream.finish(&[]).expect("finish");
    });
    let reader = Reader::open(
        Box::new(Object(bytes)),
        [1; 16],
        0,
        ResourceBudget::new(1 << 30).into(),
    )
    .expect("open");
    let (verified, verifying) = allocations(|| reader.verify());
    verified.expect("verify");
    (written, verifying)
}

/// Allocations to walk a frozen memtable of `rows` keys a second time, after
/// the first walk has made every handle shareable.
fn revisit(rows: usize) -> u64 {
    let memtable = SkipListMemtable::new();
    for index in 0..rows {
        memtable
            .put_with_seq(key(index), vec![7; 100], index as u64 + 1, None)
            .expect("put");
    }
    let budget = ResourceBudget::new(1 << 30);
    let walk = || {
        let mut visited = 0;
        memtable
            .visit_frozen_versions(&budget, |_, _, _, _, _| {
                visited += 1;
                Ok(())
            })
            .expect("visit");
        visited
    };
    walk();
    let (visited, count) = allocations(walk);
    assert_eq!(visited, rows);
    count
}

#[test]
fn should_not_allocate_per_row_when_writing_and_verifying_a_table() {
    // Arrange
    let extra_rows = 10_000;

    // Act
    let (small_write, small_verify) = write_and_verify(10_000);
    let (large_write, large_verify) = write_and_verify(10_000 + extra_rows);

    // Assert: what grows with the rows is per page and per restart interval.
    let allowed = extra_rows as u64 / 2;
    assert!(
        large_write - small_write < allowed,
        "writing: {small_write} then {large_write} allocations"
    );
    assert!(
        large_verify - small_verify < allowed,
        "verifying: {small_verify} then {large_verify} allocations"
    );
}

#[test]
fn should_not_allocate_per_row_when_walking_a_frozen_memtable() {
    // Arrange
    let extra_rows = 10_000;

    // Act
    let small = revisit(10_000);
    let large = revisit(10_000 + extra_rows);

    // Assert
    assert!(
        large - small < 100,
        "{small} then {large} allocations per walk"
    );
}
