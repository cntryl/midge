//! Raw merges and snapshot scans pin one validated path through the point
//! index. A single scratch buffer reconstructs the compressed leaf fences.
use super::{
    invalid, Bytes, Child, Directory, KeyState, Kind, MidgeError, MidgeResult, Page, ReadAhead,
    Reader, ResourceReservation,
};
use crate::sst::cache::CacheFill;
use crate::sst::rows::{
    next_snapshot_state, BlockEntryCursor, RawRows, ScanEntry, ScanIntervalScratch,
};
use crate::sst::traits::RawSstVersion;
use crate::sst::v12::directory::MAX_DEPTH;
use std::sync::Arc;

struct Branch {
    directory: Arc<Directory>,
    next: usize,
}

struct PointPath {
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    reverse: bool,
    continues: bool,
    path: Vec<Branch>,
    fence: Vec<u8>,
    fence_charge: Option<ResourceReservation>,
    _bounds: ResourceReservation,
}

impl PointPath {
    fn new(
        reader: &Reader<'_>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
    ) -> MidgeResult<Self> {
        let capacity = MAX_DEPTH as usize + 1;
        let bytes = (std::mem::size_of::<Branch>() + std::mem::size_of::<Directory>()) * capacity
            + start.as_ref().map_or(0, Vec::capacity)
            + end.as_ref().map_or(0, Vec::capacity);
        let bounds = reader.reserve_walk(bytes, "V12 point cursor path and bounds")?;
        let mut cursor = Self {
            start,
            end,
            reverse,
            continues: false,
            path: Vec::with_capacity(capacity),
            fence: Vec::new(),
            fence_charge: None,
            _bounds: bounds,
        };
        if let Some(handle) = reader.footer.points {
            if !matches!((&cursor.start, &cursor.end), (Some(a), Some(b)) if a >= b) {
                cursor.push(reader, reader.root_directory(handle, Kind::PointIndex)?)?;
            }
        }
        Ok(cursor)
    }

    fn push(&mut self, reader: &Reader<'_>, directory: Arc<Directory>) -> MidgeResult<()> {
        let bytes = directory.key_bound();
        if bytes > self.fence.capacity() {
            // The fence is scratch. Release its old allocation before asking
            // the reader to admit the replacement.
            self.fence = Vec::new();
            self.fence_charge = None;
            self.fence_charge = Some(reader.reserve_walk(bytes, "V12 point cursor fence")?);
            self.fence = Vec::with_capacity(bytes);
        }
        let next = if self.reverse {
            // The first page whose inclusive fence reaches the exclusive end
            // may still contain earlier keys. Start there and filter its rows.
            match &self.end {
                Some(end) => {
                    (directory.seek(end, u64::MAX, &mut self.fence)? + 1).min(directory.count)
                }
                None => directory.count,
            }
        } else {
            match &self.start {
                Some(start) => directory.seek(start, u64::MAX, &mut self.fence)?,
                None => 0,
            }
        };
        self.path.push(Branch { directory, next });
        Ok(())
    }

    fn next_leaf(
        &mut self,
        reader: &Reader<'_>,
        mut read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<Option<Child>> {
        while let Some(branch) = self.path.last_mut() {
            let dir = &branch.directory;
            if (self.reverse && branch.next == 0) || (!self.reverse && branch.next == dir.count) {
                self.path.pop();
                continue;
            }
            let index = if self.reverse {
                branch.next -= 1;
                branch.next
            } else {
                branch.next += 1;
                branch.next - 1
            };
            let point = dir.point(index, &mut self.fence)?;
            let child = point.child;
            let depth = dir.depth;
            if depth == 0 {
                self.continues = point.continues;
                return Ok(Some(child));
            }
            // The data pages around an index page are adjacent, so the window
            // stays useful unless the index page needs its memory.
            let page = match reader.read_child(child, Kind::PointIndex) {
                Err(MidgeError::ResourceLimit(_))
                    if read_ahead.as_deref_mut().is_some_and(ReadAhead::clear_scan) =>
                {
                    reader.read_child(child, Kind::PointIndex)?
                }
                page => page?,
            };
            let directory = Directory::parse(&page, child.handle.offset, true)?;
            if directory.depth + 1 != depth {
                return Err(invalid("wrong point depth"));
            }
            self.push(reader, Arc::new(directory))?;
        }
        Ok(None)
    }

    fn needs_lookahead(&mut self, key: &[u8]) -> MidgeResult<bool> {
        if !self.reverse {
            // Forward scans must validate duplicates of the same sequence.
            // Lower sequences in later pages cannot displace a winner.
            return Ok(self.continues);
        }
        // Reverse scans have to find all newer versions. The preceding
        // leaf's inclusive upper key can rule out a match. Across directory
        // boundaries, retain lookahead until we inspect the previous leaf.
        let Some(branch) = self.path.last() else {
            return Ok(false);
        };
        let Some(index) = branch.next.checked_sub(1) else {
            return Ok(self.path.len() > 1);
        };
        branch.directory.point(index, &mut self.fence)?;
        Ok(self.fence.as_slice() >= key)
    }
}

pub struct RawCursor<'a> {
    reader: Arc<Reader<'a>>,
    points: PointPath,
    block: Option<Arc<Page>>,
    rows: RawRows,
    failed: Option<MidgeError>,
    read_ahead: Option<ReadAhead>,
}

impl<'a> Reader<'a> {
    /// Stream physical versions in compaction order over `[start, end)`.
    /// The reader's memory budget covers the path, scratch and yielded row.
    ///
    /// # Errors
    /// Refuses a corrupt index, failed read or insufficient memory.
    pub fn raw_version_cursor(
        self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> MidgeResult<RawCursor<'a>> {
        RawCursor::from_shared(Arc::new(self.without_cache()), start, end)
    }
}

impl<'a> RawCursor<'a> {
    pub(super) fn from_shared(
        reader: Arc<Reader<'a>>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> MidgeResult<Self> {
        let points = PointPath::new(&reader, start, end, false)?;
        Ok(Self {
            reader,
            points,
            block: None,
            rows: RawRows::default(),
            failed: None,
            read_ahead: None,
        })
    }

    pub(super) fn with_compaction_read_ahead(mut self) -> Self {
        self.read_ahead = ReadAhead::for_compaction(self.reader.file.as_ref(), &self.reader.memory);
        self
    }
}

impl RawCursor<'_> {
    fn advance(&mut self) -> MidgeResult<Option<RawSstVersion>> {
        loop {
            if let Some(page) = &self.block {
                if let Some(row) = self.rows.next(
                    &page.data,
                    Some(&self.reader.memory),
                    self.points.start.as_deref(),
                    None,
                )? {
                    if self.points.end.as_ref().is_some_and(|end| &row.key >= end) {
                        self.points.path.clear();
                        self.block = None;
                        self.rows = RawRows::default();
                        self.read_ahead = None;
                        return Ok(None);
                    }
                    // The yielded version owns its bytes. Keep its reservation
                    // until the next advance, but release a spent page before
                    // the merge heap takes ownership of a large last row.
                    if self.rows.exhausted() {
                        self.block = None;
                    }
                    return Ok(Some(row));
                }
            }
            self.rows = RawRows::default();
            self.block = None;
            let Some(child) = self.points.next_leaf(&self.reader, None)? else {
                self.read_ahead = None;
                return Ok(None);
            };
            self.block = Some(self.reader.read_child_with_read_ahead(
                child,
                Kind::Points,
                self.read_ahead.as_mut(),
            )?);
        }
    }
}

impl Iterator for RawCursor<'_> {
    type Item = MidgeResult<RawSstVersion>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.failed {
            return Some(Err(error.replay()));
        }
        match self.advance() {
            Ok(row) => row.map(Ok),
            Err(error) => {
                self.points.path.clear();
                self.block = None;
                self.rows = RawRows::default();
                self.read_ahead = None;
                self.failed = Some(error.replay());
                Some(Err(error))
            }
        }
    }
}

enum ScanReader<'a> {
    Borrowed(&'a Reader<'a>),
    Pinned(Arc<Reader<'a>>),
}

impl<'a> std::ops::Deref for ScanReader<'a> {
    type Target = Reader<'a>;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(reader) => reader,
            Self::Pinned(reader) => reader,
        }
    }
}

/// A point-state scan keeps only the current index path, a restart
/// interval and the first entry of the following key.
pub struct SnapshotCursor<'a> {
    reader: ScanReader<'a>,
    points: PointPath,
    snapshot: u64,
    now: Option<u64>,
    entries: Option<BlockEntryCursor>,
    pending: Option<ScanEntry>,
    skip_older: Option<Bytes>,
    failed: Option<MidgeError>,
    fill: Option<CacheFill>,
    seek: bool,
    read_ahead: ReadAhead,
}

impl Reader<'_> {
    /// Scan points in `[start, end)`, selecting one state per visible key.
    /// Range tombstones are a separate input to the caller's merge, as in
    /// the V5 state scan. Expired winners become tombstones at `now`.
    ///
    /// # Errors
    /// Returns an error for invalid index pages, I/O or insufficient memory.
    /// Iteration also checks each data page and duplicate version it reaches.
    pub fn state_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        snapshot: u64,
        now: u64,
    ) -> MidgeResult<SnapshotCursor<'_>> {
        Ok(SnapshotCursor {
            reader: ScanReader::Borrowed(self),
            points: PointPath::new(self, start, end, reverse)?,
            snapshot,
            now: Some(now),
            entries: None,
            pending: None,
            skip_older: None,
            failed: None,
            fill: None,
            seek: true,
            read_ahead: ReadAhead::default(),
        })
    }
}

impl<'a> Reader<'a> {
    /// Pin the table for a lazy engine merge. The caller applies range
    /// tombstones and TTL after resolving versions from every source.
    ///
    /// # Errors
    /// Rejects invalid index pages, failed reads and insufficient memory.
    pub fn raw_state_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        snapshot: u64,
    ) -> MidgeResult<SnapshotCursor<'a>> {
        Ok(SnapshotCursor {
            reader: ScanReader::Pinned(Arc::clone(self)),
            points: PointPath::new(self, start, end, reverse)?,
            snapshot,
            now: None,
            entries: None,
            pending: None,
            skip_older: None,
            failed: None,
            fill: None,
            seek: true,
            read_ahead: ReadAhead::default(),
        })
    }
}

impl SnapshotCursor<'_> {
    /// Enable block-cache lookups and choose which scan misses should be retained.
    #[must_use]
    pub fn with_cache_fill(mut self, fill: CacheFill) -> Self {
        self.fill = Some(fill);
        self
    }

    fn next_entry(&mut self, resolving: Option<&[u8]>) -> MidgeResult<Option<ScanEntry>> {
        loop {
            if let Some(entries) = self.entries.as_mut() {
                let entry = match entries.next() {
                    Err(MidgeError::ResourceLimit(_)) if self.read_ahead.clear_scan() => {
                        entries.next()?
                    }
                    result => result?,
                };
                if let Some(entry) = entry {
                    let below = self
                        .points
                        .start
                        .as_ref()
                        .is_some_and(|start| entry.key.as_ref() < start.as_slice());
                    let above = self
                        .points
                        .end
                        .as_ref()
                        .is_some_and(|end| entry.key.as_ref() >= end.as_slice());
                    if (self.points.reverse && below) || (!self.points.reverse && above) {
                        self.points.path.clear();
                        self.entries = None;
                        return Ok(None);
                    }
                    if below || above || self.skip_older.as_ref() == Some(&entry.key) {
                        continue;
                    }
                    self.skip_older = None;
                    return Ok(Some(entry));
                }
                if let Some(key) = resolving {
                    if !self.points.needs_lookahead(key)? {
                        return Ok(None);
                    }
                }
            }
            let scratch = self
                .entries
                .take()
                .map_or_else(ScanIntervalScratch::default, BlockEntryCursor::into_scratch);
            let Some(child) = self
                .points
                .next_leaf(&self.reader, Some(&mut self.read_ahead))?
            else {
                return Ok(None);
            };
            let read_ahead = (self.fill != Some(CacheFill::Normal)).then_some(&mut self.read_ahead);
            let page = match self.fill {
                Some(fill) => self.reader.cached_child(
                    child,
                    Kind::Points,
                    self.seek || fill == CacheFill::Normal,
                    read_ahead,
                )?,
                None => self
                    .reader
                    .read_child_with_read_ahead(child, Kind::Points, read_ahead)?,
            };
            self.seek = false;
            self.entries = Some(BlockEntryCursor::new(
                page.data.clone(),
                self.points.reverse,
                Some(self.reader.memory.clone()),
                scratch,
            )?);
        }
    }
}

impl Iterator for SnapshotCursor<'_> {
    type Item = MidgeResult<(Bytes, KeyState)>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.failed {
            return Some(Err(error.replay()));
        }
        let mut pending = self.pending.take();
        let result = next_snapshot_state(&mut pending, self.snapshot, self.now, |key| {
            self.next_entry(key)
        });
        match result {
            Ok(row) => {
                if pending.is_none() && !self.points.reverse {
                    self.skip_older = row.as_ref().map(|(key, _)| key.clone());
                }
                self.pending = pending;
                if row.is_none() {
                    self.read_ahead.clear_scan();
                }
                row.map(Ok)
            }
            Err(error) => {
                self.points.path.clear();
                self.entries = None;
                self.skip_older = None;
                self.read_ahead.clear_scan();
                self.failed = Some(error.replay());
                Some(Err(error))
            }
        }
    }
}
