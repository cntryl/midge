use super::*;
use crate::sst::traits::{CompactionCursors, RawSstVersionCursor};
use std::ops::Range;
use std::sync::mpsc;

const WINDOW: usize = 512 * 1024;
const ROWS: u32 = 768;
const HEAD: u32 = 4;

struct RemoteObject {
    object: Object,
    retained: Option<mpsc::Sender<Arc<ResourceReservation>>>,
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
        self.object.read_at(offset, len)
    }
}

fn remote_cursor(
    object: Object,
    pool: &ResourceBudget,
    retained: Option<mpsc::Sender<Arc<ResourceReservation>>>,
) -> MidgeResult<CompactionCursors> {
    Reader::open(
        Box::new(RemoteObject { object, retained }),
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
