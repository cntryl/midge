use super::*;
use crate::sst::traits::{CompactionCursors, RawSstVersionCursor};
use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc;

const WINDOW: usize = 512 * 1024;
const ROWS: u32 = 768;
const HEAD: u32 = 4;

struct RemoteObject {
    object: Object,
    retained: Option<mpsc::Sender<Arc<ResourceReservation>>>,
    on_read: Option<Box<dyn Fn(u64, u64) + Send + Sync>>,
}

impl ReadFile for RemoteObject {
    fn len(&self) -> FsResult<u64> {
        self.object.len()
    }

    fn prefers_read_ahead(&self) -> bool {
        true
    }

    fn read_at(&self, _offset: u64, _len: u64) -> FsResult<Bytes> {
        panic!("compaction submitted an uncharged range")
    }

    fn read_at_charged(
        &self,
        offset: u64,
        len: u64,
        reservation: Arc<ResourceReservation>,
    ) -> FsResult<Bytes> {
        assert_eq!(reservation.bytes() as u64, len);
        if len == WINDOW as u64 {
            if let Some(retained) = &self.retained {
                let _ = retained.send(reservation);
            }
        }
        if let Some(on_read) = &self.on_read {
            on_read(offset, len);
        }
        self.object.read_at(offset, len)
    }
}

fn remote_cursor(
    object: Object,
    pool: &ResourceBudget,
    retained: Option<mpsc::Sender<Arc<ResourceReservation>>>,
) -> MidgeResult<CompactionCursors> {
    Reader::open(
        Box::new(RemoteObject {
            object,
            retained,
            on_read: None,
        }),
        [1; 16],
        4,
        pool.clone().into(),
    )?
    .compaction_cursors()
}

fn assert_rows(cursor: &mut RawSstVersionCursor, keys: Range<u32>) -> MidgeResult<()> {
    for key in keys {
        let row = cursor.next().expect("missing compaction version")?;
        assert_eq!(row.key, key.to_be_bytes());
        assert_eq!(row.seq, u64::from(key) + 1);
    }
    Ok(())
}

#[test]
fn should_reclaim_only_idle_compaction_bytes_when_a_sibling_needs_memory() -> MidgeResult<()> {
    // Arrange: two active inputs fill the shared speculation allowance.
    let pool = ResourceBudget::new(16 * WINDOW);
    let object = table(
        (0..ROWS).map(|key| point(&key.to_be_bytes(), u64::from(key) + 1, 1)),
        &[],
    );
    let (retain, callbacks) = mpsc::channel();
    let mut first = remote_cursor(
        object.clone(),
        &pool.child_with_shared_read_ahead(pool.limit()),
        Some(retain),
    )?;
    let mut second = remote_cursor(
        object,
        &pool.child_with_shared_read_ahead(pool.limit()),
        None,
    )?;
    assert_rows(&mut first.versions, 0..HEAD)?;
    assert_rows(&mut second.versions, 0..HEAD)?;
    let callback = callbacks
        .try_recv()
        .expect("first window reached the transport");
    assert!(pool.reserve_read_ahead(1).is_err());
    drop(callback.reserve_related(4096, "transport workspace")?);
    let used = pool.used();
    let competing = pool.child(pool.limit());
    let required = pool.limit() - used + 2 * WINDOW;

    // Act: a sibling's mandatory reservation can reclaim both idle windows.
    // The first transport still holds one grant after yielding its response.
    let refused = competing.reserve(required, "competing compaction");
    let after_reclaim = pool.used();
    drop((callback, callbacks));
    let admitted = competing.reserve(required, "competing compaction")?;

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(after_reclaim, used - WINDOW);
    assert_eq!(pool.used(), pool.limit());
    drop(admitted);
    for cursor in [&mut first.versions, &mut second.versions] {
        assert_rows(cursor, HEAD..ROWS)?;
        assert!(cursor.next().is_none());
    }
    drop((first, second));
    assert_eq!(pool.used(), 0);
    Ok(())
}

#[test]
fn should_keep_sharing_range_decodes_when_a_fetched_window_blocks_range_scratch() -> MidgeResult<()>
{
    // Arrange: each large tombstone gets its own frame. The first two
    // requested keys share a frame and the third needs the adjacent frame.
    let ranges: Vec<_> = (0..32_u8)
        .map(|index| {
            let mut start = vec![0; 1600];
            let mut end = vec![0; 1600];
            start[0] = index * 2;
            end[0] = index * 2 + 1;
            RangeTombstone::new(start, end, u64::from(index) + 1)
        })
        .collect();
    let object = table([], &ranges);
    let pool = ResourceBudget::new(1024 * 1024);
    let pressure = Arc::new(parking_lot::Mutex::new(None));
    let on_read = {
        let pool = pool.clone();
        let pressure = Arc::clone(&pressure);
        move |offset, length| {
            if offset == 0 && length > 4096 {
                let mut held = pressure.lock();
                assert!(held.is_none());
                // Leave room for one decoded frame while the merged bytes
                // are held. Copying the range bounds needs additional space.
                let one_frame = usize::try_from(length / 2).unwrap();
                *held = Some(
                    pool.reserve(pool.limit() - pool.used() - one_frame, "concurrent read")
                        .unwrap(),
                );
            }
        }
    };
    let reader = Reader::open(
        Box::new(RemoteObject {
            object,
            retained: None,
            on_read: Some(Box::new(on_read)),
        }),
        [1; 16],
        4,
        pool.clone().into(),
    )?
    .without_cache();
    let mut covers = Vec::new();

    // Act
    let shared = reader.try_batch_raw_states(
        &[&[0, 1], &[0, 2], &[2, 1]],
        u64::MAX,
        |_, point, cover, _| {
            assert_eq!(point, KeyState::Absent);
            covers.push(cover);
            Ok(())
        },
    )?;

    // Assert
    assert!(
        pressure.lock().is_some(),
        "the first read must have been coalesced"
    );
    assert!(
        shared,
        "dropping the window must let the grouped read finish"
    );
    assert_eq!(covers, [Some(1), Some(1), Some(2)]);
    assert_eq!(reader.read_counts().1, 2);
    drop((reader, pressure));
    assert_eq!(pool.used(), 0);
    Ok(())
}

fn scan_bytes(reverse: bool) -> MidgeResult<(u64, u64)> {
    let object = multilevel_table();
    let size = object.len().unwrap();
    let pool = ResourceBudget::new(16 * WINDOW);
    let fetched = Arc::new(AtomicU64::new(0));
    let on_read = {
        let fetched = Arc::clone(&fetched);
        move |_, length| {
            fetched.fetch_add(length, Ordering::Relaxed);
        }
    };
    let reader = Reader::open(
        Box::new(RemoteObject {
            object,
            retained: None,
            on_read: Some(Box::new(on_read)),
        }),
        [1; 16],
        4,
        pool.into(),
    )?
    .without_cache();
    let rows = reader
        .state_scan(None, None, reverse, u64::MAX, 0)?
        .try_fold(0, |rows, row| row.map(|_| rows + 1))?;
    assert_eq!(rows, 6_000);
    Ok((fetched.load(Ordering::Relaxed), size))
}

#[test]
fn should_download_each_byte_about_once_when_a_scan_crosses_index_pages() -> MidgeResult<()> {
    // Act
    let (forward, size) = scan_bytes(false)?;
    let (reverse, _) = scan_bytes(true)?;

    // Assert
    let most = size + WINDOW as u64;
    assert!(forward <= most, "{forward} bytes of a {size} byte file");
    assert!(reverse <= most, "{reverse} bytes of a {size} byte file");
    Ok(())
}

#[test]
fn should_give_up_the_scan_window_when_an_index_page_needs_its_memory() -> MidgeResult<()> {
    // Arrange: once a window is fetched, nothing else fits beside it.
    let pool = ResourceBudget::new(16 * WINDOW);
    let pressure = Arc::new(parking_lot::Mutex::new(None));
    let on_read = {
        let (pool, pressure) = (pool.clone(), Arc::clone(&pressure));
        move |_, length| {
            let mut held = pressure.lock();
            if length == WINDOW as u64 && held.is_none() {
                let free = pool.limit() - pool.used();
                *held = Some(pool.reserve(free - 16 * 1024, "concurrent read").unwrap());
            }
        }
    };
    let reader = Reader::open(
        Box::new(RemoteObject {
            object: multilevel_table(),
            retained: None,
            on_read: Some(Box::new(on_read)),
        }),
        [1; 16],
        4,
        pool.clone().into(),
    )?
    .without_cache();

    // Act
    let rows = reader
        .state_scan(None, None, false, u64::MAX, 0)?
        .try_fold(0, |rows, row| row.map(|_| rows + 1))?;

    // Assert
    assert!(pressure.lock().is_some(), "the scan must fetch a window");
    assert_eq!(rows, 6_000);
    drop((reader, pressure));
    assert_eq!(pool.used(), 0);
    Ok(())
}
