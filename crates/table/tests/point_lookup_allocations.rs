//! A warm point lookup costs no heap allocation that grows with the table's
//! contents: range pages are read in place and hit keys are rebuilt inline.

use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsResult, ReadFile};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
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

/// A table of `rows` points at sequence 1 and `ranges` disjoint deletions at
/// sequence 2, each covering one key past the points.
fn open_table(rows: usize, ranges: usize) -> Reader<'static> {
    let budget = ResourceBudget::new(1 << 30);
    let builder = Builder {
        table: [1; 16],
        family: 0,
        page_bytes: 64 * 1024,
        compression: cntryl_midge_core::codec::CompressionPolicy::None,
    };
    let mut bytes = Vec::new();
    let mut stream = builder.stream(&mut bytes, &budget).expect("stream");
    for index in 0..rows {
        stream
            .push_borrowed(&key(index), Some(&[7; 100]), 1, EntryType::Put, None)
            .expect("push");
    }
    let tombstones: Vec<_> = (0..ranges)
        .map(|index| {
            let start = key(rows + index);
            let mut end = start.clone();
            end.push(0);
            RangeTombstone::new(start, end, 2)
        })
        .collect();
    stream.finish(&tombstones).expect("finish");
    Reader::open(
        Box::new(Object(bytes)),
        [1; 16],
        0,
        ResourceBudget::new(1 << 30).into(),
    )
    .expect("open")
}

#[test]
fn should_allocate_independently_of_tombstone_count_when_a_warm_lookup_checks_ranges() {
    // Arrange
    let rows = 100;
    let few = open_table(rows, 16);
    let many = open_table(rows, 500);
    let covered = key(rows + 15);
    for reader in [&few, &many] {
        reader.get(&covered, u64::MAX, 0).expect("warm lookup");
    }

    // Act
    let (few_state, few_allocations) = allocations(|| few.get(&covered, u64::MAX, 0));
    let (many_state, many_allocations) = allocations(|| many.get(&covered, u64::MAX, 0));

    // Assert
    assert_eq!(few_state.expect("lookup"), KeyState::Tombstone(2));
    assert_eq!(many_state.expect("lookup"), KeyState::Tombstone(2));
    assert_eq!(few_allocations, many_allocations);
}

#[test]
fn should_not_allocate_when_a_resident_point_lookup_hits() {
    // Arrange
    let reader = open_table(2_000, 0);
    let wanted = key(1_037);
    reader.get(&wanted, u64::MAX, 0).expect("warm lookup");

    // Act
    let (state, count) = allocations(|| reader.get(&wanted, u64::MAX, 0));

    // Assert
    let state = state.expect("lookup");
    assert!(matches!(state, KeyState::Value(ref value, 1, None, _) if value.len() == 100));
    assert_eq!(count, 0);
}
